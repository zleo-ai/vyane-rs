use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};
use vyane_core::Sandbox;
use vyane_goal::{GoalContinuitySignalKind, GoalStatus, TakeoverDecision};
use vyane_workflow::WorkflowRunId;

/// Dispatch, fan out, and inspect Vyane model runs.
#[derive(Debug, Parser)]
#[command(
    name = "vyane",
    bin_name = "vyane",
    version = env!("VYANE_CLI_VERSION"),
    about = "Run configured AI targets with failover and a local run ledger.",
    long_about = "Vyane assembles configured providers, protocols, CLI harnesses, the dispatch kernel, and local storage into one command-line tool."
)]
pub struct Cli {
    /// Config file to load instead of the default user + project files.
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Validate configuration and show local readiness.
    Check(CheckArgs),
    /// Generate a starter Vyane configuration file (non-interactive).
    Init(InitArgs),
    /// List, show, plan, and edit configured profiles.
    #[command(
        subcommand,
        long_about = "List and show non-secret profile metadata, print a four-layer activation plan, or edit an existing profile. list and show read configuration and do not read secrets files or environment values. plan prints the activation plan for one profile and does not start a harness, write a file, or change routing. write updates model, models, or description on an existing profile in one file. write accepts --dry-run and --json. JSON output uses the vyane-profile.v1 schema. A symlink or junction is refused. Configuration errors exit 2. Secret values are not printed."
    )]
    Profile(ProfileCommand),
    /// Run one task against a profile, provider/model, or auto-routed target.
    Dispatch(DispatchArgs),
    /// Run one task against several targets concurrently.
    Broadcast(BroadcastArgs),
    /// Run an opt-in multi-participant consensus roundtable.
    #[command(
        long_about = "Ask two to eight participants for bounded stances and print the consensus verdict. The service roundtable runner checks the topic, participant ids, round count, and quorum. A topic that is empty or not allowed, fewer than two participants, more than eight, a duplicated id, or a round count outside 1 through 8 is rejected. Quorum must be from 1 through the participant count; omit it to require every participant. --threshold is an alias of --quorum. Rejected input exits 2 and does not open runtime storage. Without --ballot, each turn is dispatched through the configured runtime. With --ballot, stances are read from id=stance:reason in order, configuration is not read, and runtime storage is not opened. --json prints one vyane-roundtable.v1 document. The topic is not included in the output."
    )]
    Roundtable(RoundtableArgs),
    /// Show recent run ledger records.
    History(HistoryArgs),
    /// Export the live run ledger as CSV, JSON, or Markdown.
    #[command(
        long_about = "Export the live run ledger as CSV, JSON, or Markdown. Reads ledger.jsonl for the local owner and does not modify it. Does not read history-archive. Run records have no source field, so there is no --source filter and no source column. timestamp is started_at. duration_seconds is finished_at minus started_at. task_digest is always included. task_preview is included only when that row stored one. The command does not reconstruct a prompt."
    )]
    Export(ExportArgs),
    /// Rate your runs from 1 to 5 and list the ratings.
    #[command(subcommand)]
    Feedback(FeedbackCommand),
    /// Delete local ledger and feedback files; never deletes history-archive/.
    #[command(
        long_about = "Delete the local run ledger and feedback file. WHAT is all (the default), history, or feedback. history removes ledger.jsonl and a sibling temporary rotate file whose name ends in .rotate and belongs to that ledger, such as ledger.jsonl.rotate. feedback removes feedback.jsonl. all is those two. --dry-run prints what would be removed and deletes nothing. Without --dry-run, --yes is required; otherwise the command exits 2 and leaves every file in place. history-archive/ is never deleted, including a directory placed by hand. sessions/, workflows/, worktrees/, and the goal, task, agent, and message SQLite files are not targets. audit, status, and benchmark are rejected."
    )]
    Clean(CleanArgs),
    /// Rotate an oversized live ledger into monthly history archives.
    #[command(
        long_about = "Rotate the older half of an oversized live ledger into monthly gzip files under history-archive/. The month is the UTC year and month of started_at. A line with no usable started_at, including a line that is not JSON, goes to undated.jsonl.gz. A live file at or below the cap is left untouched, and committed archive files are never deleted. --dry-run previews that cut and does not modify ledger.jsonl or create history-archive/. --max-bytes is the exclusive size cap in bytes; the default is 10485760, and 0 exits 2 without reading or writing the filesystem. --json prints one vyane-archive.v1 document. Single-writer contract: this command does not take the ledger append lock and does not hold an open handle on ledger.jsonl across the rotation. JsonlLedger locks that live file itself, and the rotation replaces it with rename. Do not run archive at the same time as a writer on the same live file. vyane history, vyane export, vyane clean, and JsonlLedger::append stay unchanged."
    )]
    Archive(ArchiveArgs),
    /// List saved session records.
    Sessions(SessionsArgs),
    /// Inspect and safely reset local continuity sessions.
    #[command(subcommand)]
    Session(SessionCommand),
    /// Run, resume, and list declarative workflows.
    #[command(subcommand)]
    Workflow(WorkflowCommand),
    /// Run a built-in multi-model review pipeline (implement → review → synthesize).
    Review(ReviewArgs),
    /// Show what the router would pick for a task (dry-run, no dispatch).
    Route(RouteArgs),
    /// Print a read-only view of the local quota snapshot.
    #[command(
        long_about = "Print a read-only view of the local quota snapshot as one quota-snapshot-read.v1 JSON document. state is fresh, stale, or missing. The command does not probe a provider, write the file, or change routing."
    )]
    QuotaSnapshot(QuotaSnapshotArgs),
    /// Inspect configured subscription fees and local API-equivalent quota views (read-only).
    #[command(subcommand)]
    Quota(QuotaCommand),
    /// Inspect and manage detached background runs.
    #[command(subcommand)]
    Task(TaskCommand),
    /// Start the bearer-authenticated loopback HTTP API server.
    Serve(ServeArgs),
    /// Run and control the authenticated local workflow daemon.
    #[command(subcommand)]
    Daemon(DaemonCommand),
    /// Use a local SQLite inbox; this is not authenticated A2A protocol transport.
    #[command(subcommand)]
    A2a(A2aCommand),
    /// Record same-machine session presence in a local JSON table.
    #[command(subcommand)]
    Presence(PresenceCommand),
    /// Create, inspect, and advance owner-scoped local goals.
    #[command(subcommand)]
    Goal(GoalCommand),
    /// Serve an Agent Client Protocol echo shell over stdio.
    #[command(
        long_about = "Serve a canned Agent Client Protocol stub over stdio. The --stub flag is optional and selects this same stub, which is the default. Answers initialize and session/new, then streams a plan, framed echo chunks, and a demo tool call. A session/cancel during the turn stops it with stopReason cancelled. Does not dispatch, read configuration or credentials, call a model, or create a state database."
    )]
    Acp(AcpArgs),
    /// List read-only items that are waiting for a human.
    Waiting(WaitingArgs),
    /// Read-only process liveness views.
    #[command(
        long_about = "Read-only process liveness views. sandbox-orphans lists Codex Linux sandbox processes reparented to systemd --user, PID 1, or a subreaper. It only reads procfs and does not signal or stop any process."
    )]
    Liveness {
        /// Emit machine-readable JSON.
        #[arg(long, global = true)]
        json: bool,
        #[command(subcommand)]
        command: LivenessCommand,
    },
    /// Run the MCP server over stdio (default) or an opt-in loopback HTTP listener.
    Mcp(McpArgs),
    /// Verify local MCP stdio startup with a real MCP client.
    McpSmoke(McpSmokeArgs),
    /// Internal: execute a detached run. Not for direct use.
    #[command(name = "__worker", hide = true)]
    Worker(WorkerArgs),
}

/// Arguments for `vyane mcp`.
#[derive(Debug, Args)]
pub struct McpArgs {
    /// Serve MCP JSON-RPC 2.0 over a loopback HTTP/1.1 listener (`127.0.0.1:<port>` or `[::1]:<port>`) instead of stdio. Non-loopback addresses are rejected.
    #[arg(long, value_name = "ADDR")]
    pub http: Option<String>,

    /// Environment variable name holding the required Bearer token for `--http` requests. Never pass raw tokens on the command line.
    #[arg(long, value_name = "ENV_NAME", requires = "http")]
    pub bearer_env: Option<String>,

    /// HTTP endpoint path for `--http` requests (default: `/mcp`).
    #[arg(long, value_name = "PATH", requires = "http")]
    pub http_path: Option<String>,
}

/// Arguments for `vyane mcp-smoke`.
#[derive(Debug, Args)]
pub struct McpSmokeArgs {
    /// MCP client read timeout in seconds (default: 10).
    #[arg(
        long,
        value_name = "SECONDS",
        allow_negative_numbers = true,
        default_value_t = 10.0
    )]
    pub timeout: f64,

    /// Maximum tool names to print (default: 13).
    #[arg(
        long,
        value_name = "N",
        allow_negative_numbers = true,
        default_value_t = 13
    )]
    pub tool_limit: i64,

    /// Output as JSON (for scripts and CI).
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct AcpArgs {
    /// Select the canned stub explicitly. Omitting the flag selects the same stub.
    #[arg(long)]
    pub stub: bool,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum WaitingWithout {
    Approvals,
    Tasks,
    Projections,
}

#[derive(Debug, Args)]
pub struct WaitingArgs {
    /// Goal database. Defaults to the goal database under the Vyane data directory.
    #[arg(long, value_name = "PATH")]
    pub goal_db: Option<PathBuf>,

    /// Kernel database. Omit it to leave the kernel sources turned off.
    #[arg(long, value_name = "PATH")]
    pub kernel_db: Option<PathBuf>,

    /// Owner whose rows are listed.
    #[arg(long, default_value = "local")]
    pub owner: String,

    /// Turn this source off. Repeat the flag to turn off more than one.
    #[arg(long, value_enum)]
    pub without: Vec<WaitingWithout>,

    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Subcommand)]
pub enum LivenessCommand {
    /// Read-only Codex sandbox orphans reparented to systemd --user, PID 1, or a subreaper.
    SandboxOrphans(SandboxOrphansArgs),
}

#[derive(Debug, Args)]
pub struct SandboxOrphansArgs {
    /// Warn when the oldest orphan is older than this many seconds (default 21600, 6 hours). Does not stop any process.
    #[arg(
        long,
        value_name = "SECONDS",
        value_parser = parse_warn_after_seconds,
        default_value_t = vyane_service::SANDBOX_ORPHAN_WARN_AFTER_SECONDS
    )]
    pub warn_after_seconds: u64,

    /// procfs root to read (default /proc). Read-only.
    #[arg(long, value_name = "PATH")]
    pub proc_root: Option<PathBuf>,
}

fn parse_warn_after_seconds(raw: &str) -> Result<u64, String> {
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("warn-after-seconds must be a non-negative integer".to_string());
    }
    raw.parse::<u64>()
        .map_err(|_| "warn-after-seconds must be a non-negative integer".to_string())
}

#[derive(Debug, Args)]
pub struct CheckArgs {
    /// Emit static configuration diagnostics as JSON without probing harnesses.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct InitArgs {
    /// Starter provider preset (`openai`, `anthropic`) or `<name>=<protocol>` (`openai_chat`, `openai_responses`, `anthropic_messages`); repeatable. Defaults to `openai` and `anthropic`.
    #[arg(long = "provider", value_name = "SPEC")]
    pub providers: Vec<String>,
    /// Default profile name to emit in the starter config.
    #[arg(long, value_name = "NAME")]
    pub default_profile: Option<String>,
    /// Destination config file path; defaults to the user config path unless `--project` is set.
    #[arg(long, value_name = "PATH", conflicts_with = "project")]
    pub output: Option<PathBuf>,
    /// Write project configuration (`.vyane/config.toml`) instead of user configuration.
    #[arg(long, conflicts_with = "output")]
    pub project: bool,
    /// Render the starter configuration without creating or modifying any files.
    #[arg(long)]
    pub dry_run: bool,
    /// Back up an existing regular config file privately (`.bak-*`) and overwrite it atomically.
    #[arg(long)]
    pub force: bool,
    /// Emit machine-readable JSON (`vyane-init.v1`).
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Subcommand)]
pub enum ProfileCommand {
    /// List configured profiles and non-secret metadata.
    List(ProfileListArgs),
    /// Show one profile's non-secret metadata.
    Show(ProfileShowArgs),
    /// Print a four-layer activation plan without starting a runtime.
    Plan(ProfilePlanArgs),
    /// Edit model, models, or description on an existing profile.
    #[command(
        long_about = "Update model, models, or description on an existing profile in one config file. With neither --config nor --project, the file is the user config. --project selects .vyane/config.toml. --config selects that file and cannot be combined with --project. The command does not create a profile. --dry-run applies the edit to a private temporary copy and leaves the selected file unchanged. The editor republishes a regular file atomically, keeps a private .bak-* backup, and may drop comments. description and the models roster are stored in the file; show reports the loaded profile fields, including model. --json prints one vyane-profile.v1 document."
    )]
    Write(ProfileWriteArgs),
}

#[derive(Debug, Args)]
pub struct ProfileListArgs {
    /// Emit machine-readable JSON (`vyane-profile.v1`).
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct ProfileShowArgs {
    /// Profile name.
    pub name: String,
    /// Emit machine-readable JSON (`vyane-profile.v1`).
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct ProfilePlanArgs {
    /// Profile name.
    pub name: String,
    /// Emit machine-readable JSON (`vyane-profile.v1`).
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct ProfileWriteArgs {
    /// Existing profile name.
    pub name: String,
    /// Model id to store. With --models, this value stays first.
    #[arg(long, value_name = "MODEL")]
    pub model: Option<String>,
    /// Models roster entry. Repeat the flag.
    #[arg(long = "models", value_name = "MODEL")]
    pub models: Vec<String>,
    /// Description to store on the profile.
    #[arg(long, value_name = "TEXT")]
    pub description: Option<String>,
    /// Refuse the edit unless the file SHA-256 matches this 64-hex digest.
    #[arg(long, value_name = "HEX")]
    pub expected_version: Option<String>,
    /// Edit a private temporary copy and do not modify the selected file.
    #[arg(long)]
    pub dry_run: bool,
    /// Edit `.vyane/config.toml` instead of the user config file.
    #[arg(long)]
    pub project: bool,
    /// Emit machine-readable JSON (`vyane-profile.v1`).
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Subcommand)]
pub enum FeedbackCommand {
    /// Record a 1-5 rating for one of your runs (`rate <RUN_ID> <RATING>` or `rate --last <RATING>`).
    Rate(FeedbackRateArgs),
    /// List your ratings, most recent first.
    List(FeedbackListArgs),
}

#[derive(Debug, Args)]
pub struct FeedbackRateArgs {
    /// Run id to rate; omit it when using --last.
    #[arg(value_name = "RUN_ID")]
    pub run_id: Option<String>,
    /// Rating from 1 (worst) to 5 (best).
    #[arg(value_name = "RATING")]
    pub rating: Option<String>,
    /// Rate your most recently recorded run; pass only RATING.
    #[arg(long)]
    pub last: bool,
    /// Who produced the rating: human (default) or auto:<rule>.
    #[arg(long, value_name = "SOURCE")]
    pub source: Option<String>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum CleanWhat {
    All,
    History,
    Feedback,
}

#[derive(Debug, Args)]
pub struct CleanArgs {
    /// What to clean.
    #[arg(value_enum, default_value = "all", value_name = "WHAT")]
    pub what: CleanWhat,
    /// Show what would be removed without actually deleting.
    #[arg(long)]
    pub dry_run: bool,
    /// Confirm deletion of local Vyane data.
    #[arg(long)]
    pub yes: bool,
}

#[derive(Debug, Args)]
pub struct ArchiveArgs {
    /// Preview the rotation. Does not modify ledger.jsonl or create history-archive/.
    #[arg(long)]
    pub dry_run: bool,

    /// Exclusive live-ledger size cap in bytes. A file of this size stays in place.
    #[arg(
        long,
        value_name = "BYTES",
        default_value_t = vyane_ledger::ROTATE_MAX_BYTES
    )]
    pub max_bytes: u64,

    /// Print one vyane-archive.v1 JSON document.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct FeedbackListArgs {
    /// Only ratings for this run id.
    #[arg(long = "run", value_name = "RUN_ID")]
    pub run_id: Option<String>,
    /// Maximum number of ratings to show; zero returns none.
    #[arg(long, default_value_t = 20)]
    pub limit: usize,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

fn discard_raw_bearer_token(_: &str) -> Result<&'static str, String> {
    Ok("discarded")
}

#[derive(Debug, Subcommand)]
pub enum A2aCommand {
    /// Queue one local message for an agent mailbox.
    Send(A2aSendArgs),
    /// List one local agent mailbox without changing delivery state.
    Inbox(A2aInboxArgs),
    /// Deliver one exact mailbox message, then acknowledge after stdout flushes.
    Read(A2aReadArgs),
    /// Read an Agent Card over authenticated HTTP.
    Discover(A2aDiscoverArgs),
    /// Submit one task over authenticated HTTP.
    HttpSend(A2aHttpSendArgs),
    /// Read one task over authenticated HTTP.
    HttpGet(A2aHttpGetArgs),
    /// Cancel one task over authenticated HTTP.
    HttpCancel(A2aHttpCancelArgs),
    /// Serve authenticated A2A HTTP on a loopback address.
    Serve(A2aServeArgs),
}

#[derive(Debug, Subcommand)]
pub enum GoalCommand {
    /// Create a queued goal.
    Create(GoalCreateArgs),
    /// Show one goal and its append-only events.
    Get(GoalGetArgs),
    /// List goals by priority and recent activity.
    List(GoalListArgs),
    /// Show the highest-priority queued goal.
    Next(GoalNextArgs),
    /// Move a queued or paused goal to in_progress.
    Start(GoalIdArgs),
    /// Atomically claim a queued goal for a worker under a lease.
    Claim(GoalClaimArgs),
    /// Atomically select and claim the highest-priority queued goal.
    ClaimNext(GoalClaimNextArgs),
    /// Heartbeat: extend the lease currently held by a worker.
    Renew(GoalClaimArgs),
    /// Take over a goal whose lease has expired.
    Reclaim(GoalClaimArgs),
    /// Record that an acceptance criterion was actually verified.
    Satisfy(GoalSatisfyArgs),
    /// Run bounded local acceptance checks and persist successful criteria.
    Verify(GoalVerifyArgs),
    /// Repeatedly verify and dispatch fresh bounded work segments until achieved or paused.
    Pursue(GoalPursueArgs),
    /// Project the current continuity next action without mutating or dispatching.
    ContinuityNext(GoalIdArgs),
    /// Queue one approval bound to the current ready takeover or review step; never dispatches.
    ContinuityQueue(GoalContinuityQueueArgs),
    /// Explicitly approve or reject one pending continuity approval.
    ContinuityDecide(GoalContinuityDecisionArgs),
    /// Consume one approved continuity approval and execute exactly once.
    ContinuityExecute(GoalContinuityExecuteArgs),
    /// Record one exact external continuity readiness signal; never dispatches.
    ContinuitySignal(GoalContinuitySignalArgs),
    /// Append a progress event without changing lifecycle state.
    Progress(GoalProgressArgs),
    /// Pause an in-progress goal; releases any lease (holder-only while leased).
    Pause(GoalReasonArgs),
    /// Resume a paused goal; resumed goals are always unleased.
    Resume(GoalResumeArgs),
    /// Mark an in-progress goal completed.
    Done(GoalDoneArgs),
    /// Mark an in-progress goal failed.
    Fail(GoalFailArgs),
    /// Cancel a queued, in-progress, or paused goal.
    Cancel(GoalReasonArgs),
}

#[derive(Debug, Args)]
pub struct GoalCommonArgs {
    /// SQLite goal database; defaults to the standard Vyane data directory.
    #[arg(long, value_name = "PATH")]
    pub db: Option<PathBuf>,
    /// Caller-selected local storage scope; not authenticated authority.
    #[arg(long, alias = "owner-user-id", default_value = "local")]
    pub owner: String,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct GoalCreateArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Goal title.
    #[arg(long)]
    pub title: String,
    /// Long-form goal description.
    #[arg(long, default_value = "")]
    pub description: String,
    /// Priority from 0 (urgent) through 4 (backlog).
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u8).range(0..=4))]
    pub priority: u8,
    /// Optional umbrella goal id.
    #[arg(long)]
    pub parent: Option<String>,
    /// Acceptance descriptor in KIND:TARGET form; repeatable.
    #[arg(long, value_name = "KIND:TARGET")]
    pub acceptance: Vec<String>,
    /// Typed quota-continuity policy as one JSON object; records intent only.
    #[arg(long, value_name = "JSON")]
    pub continuity_policy_json: Option<String>,
    /// Explicit goal id; generated when omitted.
    #[arg(long)]
    pub id: Option<String>,
}

#[derive(Debug, Args)]
pub struct GoalContinuityQueueArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Goal whose current supported ready continuity step should be queued.
    pub id: String,
    /// Existing worktree or workspace bound into the approval.
    #[arg(long, value_name = "PATH")]
    pub workdir: PathBuf,
    /// Workspace permission bound into the approval.
    #[arg(long, value_enum, default_value_t = SandboxArg::Write)]
    pub sandbox: SandboxArg,
    /// Hard one-shot execution timeout, in seconds.
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..=3600))]
    pub timeout_seconds: u64,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum GoalTakeoverDecisionArg {
    Approve,
    Reject,
}

impl From<GoalTakeoverDecisionArg> for TakeoverDecision {
    fn from(value: GoalTakeoverDecisionArg) -> Self {
        match value {
            GoalTakeoverDecisionArg::Approve => Self::Approve,
            GoalTakeoverDecisionArg::Reject => Self::Reject,
        }
    }
}

impl std::fmt::Display for GoalTakeoverDecisionArg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(TakeoverDecision::from(*self).as_str())
    }
}

#[derive(Debug, Args)]
pub struct GoalContinuityDecisionArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact durable approval id.
    pub approval_id: String,
    /// Explicit operator decision.
    #[arg(long, value_enum)]
    pub decision: GoalTakeoverDecisionArg,
    /// Auditable local operator identity.
    #[arg(long)]
    pub decided_by: String,
    /// Optional decision rationale.
    #[arg(long)]
    pub reason: Option<String>,
}

#[derive(Debug, Args)]
pub struct GoalContinuityExecuteArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact approved, unconsumed approval id. No execution option may be overridden here.
    pub approval_id: String,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum GoalContinuitySignalArg {
    #[value(name = "quota-reset", alias = "quota_reset")]
    QuotaReset,
    #[value(name = "review-checks-passed", alias = "review_checks_passed")]
    ReviewChecksPassed,
    #[value(name = "review-checks-failed", alias = "review_checks_failed")]
    ReviewChecksFailed,
}

impl From<GoalContinuitySignalArg> for GoalContinuitySignalKind {
    fn from(value: GoalContinuitySignalArg) -> Self {
        match value {
            GoalContinuitySignalArg::QuotaReset => Self::QuotaReset,
            GoalContinuitySignalArg::ReviewChecksPassed => Self::ReviewChecksPassed,
            GoalContinuitySignalArg::ReviewChecksFailed => Self::ReviewChecksFailed,
        }
    }
}

impl std::fmt::Display for GoalContinuitySignalArg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(GoalContinuitySignalKind::from(*self).as_str())
    }
}

#[derive(Debug, Args)]
pub struct GoalContinuitySignalArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Goal whose current continuity plan receives the signal.
    pub id: String,
    /// Closed signal kind.
    #[arg(value_enum)]
    pub signal: GoalContinuitySignalArg,
    /// Exact quota event currently visible on the goal.
    #[arg(long)]
    pub quota_event_id: String,
    /// Exact primary provider observed available again.
    #[arg(long)]
    pub provider: String,
    /// Exact primary harness observed available again.
    #[arg(long)]
    pub harness: String,
    /// Exact primary model observed available again.
    #[arg(long)]
    pub model: String,
    /// Bounded non-secret observer identifier.
    #[arg(long)]
    pub source: String,
    /// Public repository whose review checks were observed.
    #[arg(long, requires_all = ["pull_request", "observation_id", "observation_sequence"])]
    pub repository: Option<String>,
    /// Pull request whose review checks were observed.
    #[arg(long, requires_all = ["repository", "observation_id", "observation_sequence"], value_parser = clap::value_parser!(u64).range(1..))]
    pub pull_request: Option<u64>,
    /// Stable identifier for this distinct review-check observation.
    #[arg(long, requires_all = ["repository", "pull_request", "observation_sequence"])]
    pub observation_id: Option<String>,
    /// Strictly increasing sequence for review-check observations on this PR.
    #[arg(long, requires_all = ["repository", "pull_request", "observation_id"], value_parser = clap::value_parser!(u64).range(1..))]
    pub observation_sequence: Option<u64>,
}

#[derive(Debug, Args)]
pub struct GoalGetArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact goal id.
    pub id: String,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum GoalStatusArg {
    Queued,
    #[value(name = "in_progress")]
    InProgress,
    Paused,
    Completed,
    Failed,
    Cancelled,
}

impl std::fmt::Display for GoalStatusArg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(GoalStatus::from(*self).as_str())
    }
}

#[derive(Debug, Args)]
pub struct GoalListArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Filter by lifecycle state; repeatable.
    #[arg(long = "state")]
    pub states: Vec<GoalStatusArg>,
    /// Filter by parent goal id.
    #[arg(long)]
    pub parent: Option<String>,
    /// Maximum rows; 0 means all, up to 1000.
    #[arg(long, default_value_t = 50)]
    pub limit: usize,
}

#[derive(Debug, Args)]
pub struct GoalNextArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Transition the selected goal to in_progress before returning it.
    #[arg(long)]
    pub auto_start: bool,
}

#[derive(Debug, Args)]
pub struct GoalIdArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact goal id.
    pub id: String,
}

#[derive(Debug, Args)]
pub struct GoalProgressArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact goal id.
    pub id: String,
    /// Stable progress stage label.
    #[arg(long)]
    pub stage: String,
    /// Human-readable progress detail.
    #[arg(long)]
    pub detail: String,
    /// Caller-supplied worker identity; required while a lease is active.
    #[arg(long)]
    pub worker: Option<String>,
}

#[derive(Debug, Args)]
pub struct GoalReasonArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact goal id.
    pub id: String,
    /// Optional pause or cancellation reason.
    #[arg(long)]
    pub reason: Option<String>,
    /// Caller-supplied worker identity; required while a lease is active.
    #[arg(long)]
    pub worker: Option<String>,
}

#[derive(Debug, Args)]
pub struct GoalResumeArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact goal id.
    pub id: String,
    /// Caller-supplied worker identity; required while a lease is active.
    #[arg(long)]
    pub worker: Option<String>,
}

#[derive(Debug, Args)]
pub struct GoalDoneArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact goal id.
    pub id: String,
    /// Optional completion summary.
    #[arg(long)]
    pub summary: Option<String>,
    /// Explicitly waive unsatisfied acceptance criteria, recording an audit event.
    #[arg(long, value_name = "REASON")]
    pub waive: Option<String>,
    /// Caller-supplied worker identity; required while a lease is active.
    #[arg(long)]
    pub worker: Option<String>,
}

#[derive(Debug, Args)]
pub struct GoalClaimArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact goal id.
    pub id: String,
    /// Caller-supplied worker identity; not authenticated authority.
    #[arg(long)]
    pub worker: String,
    /// Lease duration in seconds before the claim can be reclaimed.
    #[arg(long, default_value_t = 300)]
    pub lease_seconds: u64,
}

#[derive(Debug, Args)]
pub struct GoalClaimNextArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Caller-supplied worker identity; not authenticated authority.
    #[arg(long)]
    pub worker: String,
    /// Lease duration in seconds before the claim can be reclaimed.
    #[arg(long, default_value_t = 300)]
    pub lease_seconds: u64,
}

#[derive(Debug, Args)]
pub struct GoalSatisfyArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact goal id.
    pub id: String,
    /// Zero-based acceptance criterion index.
    #[arg(long)]
    pub index: usize,
    /// Caller-supplied worker identity; required while a lease is active.
    #[arg(long)]
    pub worker: Option<String>,
}

#[derive(Debug, Args)]
pub struct GoalVerifyArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact goal id.
    pub id: String,
    /// Workdir for `cmd:` acceptance criteria; defaults to the current directory.
    #[arg(long, value_name = "PATH")]
    pub workdir: Option<PathBuf>,
    /// Maximum runtime per command, in seconds (1 through 300).
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..=300))]
    pub timeout_seconds: u64,
    /// Caller-supplied worker identity; required while a lease is active.
    #[arg(long)]
    pub worker: Option<String>,
}

#[derive(Debug, Args)]
pub struct GoalPursueArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact in-progress goal id.
    pub id: String,
    /// Profile, provider/model pair, or auto target for each fresh segment.
    #[arg(long, value_name = "TARGET")]
    pub target: String,
    /// Canonical workdir shared by verifier commands and runtime segments.
    #[arg(long, value_name = "PATH")]
    pub workdir: Option<PathBuf>,
    /// Workspace permission for each fresh segment.
    #[arg(long, value_enum, default_value_t = SandboxArg::Write)]
    pub sandbox: SandboxArg,
    /// Overall pursuit budget in seconds (1 through 86400).
    #[arg(long, default_value_t = 3600, value_parser = clap::value_parser!(u64).range(1..=vyane_goal::MAX_PURSUIT_TIMEOUT.as_secs()))]
    pub overall_timeout_seconds: u64,
    /// Runtime budget per fresh segment in seconds (1 through 3600).
    #[arg(long, default_value_t = 900, value_parser = clap::value_parser!(u64).range(1..=vyane_goal::MAX_SEGMENT_TIMEOUT.as_secs()))]
    pub segment_timeout_seconds: u64,
    /// Runtime budget per acceptance command in seconds (1 through 300).
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..=300))]
    pub verifier_timeout_seconds: u64,
    /// Maximum fresh runtime segments (1 through 64).
    #[arg(long, default_value_t = 6, value_parser = clap::value_parser!(u16).range(1..=i64::from(vyane_goal::MAX_PURSUIT_SEGMENTS)))]
    pub max_segments: u16,
    /// Pause after this many consecutive verifier/runtime failures (1 through 16).
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u16).range(1..=i64::from(vyane_goal::MAX_PURSUIT_FAILURES)))]
    pub max_failures: u16,
    /// Exact active lease holder; pursuit never runs without a lease.
    #[arg(long)]
    pub worker: String,
}

#[derive(Debug, Args)]
pub struct GoalFailArgs {
    #[command(flatten)]
    pub common: GoalCommonArgs,
    /// Exact goal id.
    pub id: String,
    /// Required failure reason.
    #[arg(long)]
    pub reason: String,
    /// Caller-supplied worker identity; required while a lease is active.
    #[arg(long)]
    pub worker: Option<String>,
}

#[derive(Debug, Args)]
pub struct A2aCommonArgs {
    /// SQLite message database; defaults to the standard Vyane data directory.
    #[arg(long, value_name = "PATH")]
    pub db: Option<PathBuf>,
    /// Caller-selected local storage scope; not authenticated authority.
    #[arg(long, alias = "owner-user-id", default_value = "local")]
    pub owner: String,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct A2aSendArgs {
    #[command(flatten)]
    pub common: A2aCommonArgs,
    /// Recipient agent mailbox id.
    pub to: String,
    /// Message body words; stdin is read when omitted.
    #[arg(num_args = 0..)]
    pub body: Vec<String>,
    /// Caller-supplied sender label; not an authenticated identity.
    #[arg(long = "from", alias = "from-code", value_name = "AGENT")]
    pub from: String,
    /// Message kind, such as message, handoff, or review.
    #[arg(long, default_value = "message")]
    pub kind: String,
    /// Delay delivery by this many whole seconds.
    #[arg(long, value_name = "SECONDS")]
    pub delay_seconds: Option<u64>,
    /// Optional conversation/thread id.
    #[arg(long = "thread-id", alias = "conversation", value_name = "ID")]
    pub thread_id: Option<String>,
    /// Optional trace id.
    #[arg(long, value_name = "ID")]
    pub trace_id: Option<String>,
    /// Payload item as KEY=VALUE or a JSON object; repeatable.
    #[arg(long, value_name = "ITEM")]
    pub payload: Vec<String>,
}

#[derive(Debug, Args)]
pub struct A2aInboxArgs {
    #[command(flatten)]
    pub common: A2aCommonArgs,
    /// Recipient agent mailbox id.
    pub to: String,
    /// Include acknowledged messages.
    #[arg(long)]
    pub include_read: bool,
    /// Include messages whose availability time is still in the future.
    #[arg(long)]
    pub include_future: bool,
    /// Maximum number of rows to return.
    #[arg(long, default_value_t = 100)]
    pub limit: usize,
}

#[derive(Debug, Args)]
pub struct A2aReadArgs {
    #[command(flatten)]
    pub common: A2aCommonArgs,
    /// Recipient agent mailbox id. Required to prevent cross-mailbox reads.
    pub to: String,
    /// Exact message id to acknowledge.
    pub message_id: String,
}

/// Shared flags for authenticated HTTP A2A client commands.
///
/// The bearer token is read from the environment variable named by
/// `--bearer-env`. A raw `--bearer` value is discarded and rejected.
#[derive(Debug, Args)]
pub struct A2aHttpAuthArgs {
    /// Environment variable that holds the bearer token. The token value is not a command argument.
    #[arg(long, value_name = "ENV_NAME")]
    pub bearer_env: String,

    /// Swallows a raw token argument so it is not echoed. The value is discarded.
    #[arg(
        long = "bearer",
        hide = true,
        value_name = "TOKEN",
        value_parser = discard_raw_bearer_token
    )]
    pub raw_bearer: Option<&'static str>,

    /// Exact host allowed over https. Repeatable. http stays limited to loopback.
    #[arg(long = "allow-host", value_name = "HOST")]
    pub allow_host: Vec<String>,

    /// Request timeout in whole seconds. Zero is rejected.
    #[arg(long, value_name = "SECONDS", default_value_t = 30)]
    pub timeout_seconds: u64,

    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct A2aDiscoverArgs {
    /// A2A HTTP endpoint. The Agent Card is read from /.well-known/agent.json on this origin.
    #[arg(long, value_name = "URL")]
    pub url: String,

    #[command(flatten)]
    pub auth: A2aHttpAuthArgs,
}

#[derive(Debug, Args)]
pub struct A2aHttpSendArgs {
    /// A2A JSON-RPC endpoint URL.
    #[arg(long, value_name = "URL")]
    pub http: String,

    #[command(flatten)]
    pub auth: A2aHttpAuthArgs,

    /// Task id.
    #[arg(long, value_name = "ID")]
    pub id: String,

    /// Optional conversation id sent with the task.
    #[arg(long = "session-id", value_name = "ID")]
    pub session_id: Option<String>,

    /// User text for the task. Stdin is read when omitted.
    #[arg(long, value_name = "TEXT")]
    pub text: Option<String>,

    /// How many recent messages to include in the response.
    #[arg(long, value_name = "N")]
    pub history_length: Option<u32>,
}

#[derive(Debug, Args)]
pub struct A2aHttpGetArgs {
    /// A2A JSON-RPC endpoint URL.
    #[arg(long, value_name = "URL")]
    pub http: String,

    #[command(flatten)]
    pub auth: A2aHttpAuthArgs,

    /// Task id.
    #[arg(long, value_name = "ID")]
    pub id: String,

    /// How many recent messages to include in the response.
    #[arg(long, value_name = "N")]
    pub history_length: Option<u32>,
}

#[derive(Debug, Args)]
pub struct A2aHttpCancelArgs {
    /// A2A JSON-RPC endpoint URL.
    #[arg(long, value_name = "URL")]
    pub http: String,

    #[command(flatten)]
    pub auth: A2aHttpAuthArgs,

    /// Task id.
    #[arg(long, value_name = "ID")]
    pub id: String,
}

#[derive(Debug, Args)]
pub struct A2aServeArgs {
    /// Loopback bind address: `127.0.0.1:<port>` or `[::1]:<port>`. Port 0 is ephemeral.
    #[arg(long, value_name = "ADDR")]
    pub bind: String,

    /// Environment variable that holds the bearer token. The token value is not a command argument.
    #[arg(long, value_name = "ENV_NAME")]
    pub bearer_env: String,

    /// Swallows a raw token argument so it is not echoed. The value is discarded.
    #[arg(
        long = "bearer",
        hide = true,
        value_name = "TOKEN",
        value_parser = discard_raw_bearer_token
    )]
    pub raw_bearer: Option<&'static str>,

    /// Agent Card name.
    #[arg(long, default_value = "vyane")]
    pub name: String,

    /// Agent Card description.
    #[arg(long, default_value = "Vyane loopback A2A task endpoint")]
    pub description: String,

    /// Agent Card version token.
    #[arg(long = "agent-version", default_value = "0.1.0")]
    pub agent_version: String,
}

/// Check in, heartbeat, leave, and list the local presence table.
///
/// The table is JSON, separate from the A2A mailbox. Card ids are opaque.
/// Prompts and tool outputs are not accepted.
#[derive(Debug, Subcommand)]
pub enum PresenceCommand {
    /// Register or refresh this session, including an opaque card id.
    Checkin(PresenceCheckinArgs),
    /// Refresh the heartbeat without changing card or status.
    Heartbeat(PresenceHeartbeatArgs),
    /// Remove this session from the online table.
    Leave(PresenceLeaveArgs),
    /// List sessions that are currently online.
    List(PresenceListArgs),
}

#[derive(Debug, Args)]
pub struct PresenceCommonArgs {
    /// Presence JSON file. Never the A2A database.
    #[arg(long, value_name = "PATH")]
    pub path: Option<PathBuf>,
    /// Unix seconds to use instead of the current time.
    #[arg(long, value_name = "SECONDS")]
    pub now: Option<f64>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct PresenceCheckinArgs {
    #[command(flatten)]
    pub common: PresenceCommonArgs,
    /// Session id.
    #[arg(long)]
    pub session: String,
    /// Display label.
    #[arg(long, default_value = "")]
    pub label: String,
    /// Repository label.
    #[arg(long, default_value = "")]
    pub repo: String,
    /// Opaque card id. The value is stored as given.
    #[arg(long, default_value = "")]
    pub card: String,
    /// One-line status. Not a prompt or tool output.
    #[arg(long, default_value = "")]
    pub status: String,
    /// Harness name.
    #[arg(long, default_value = "")]
    pub harness: String,
}

#[derive(Debug, Args)]
pub struct PresenceHeartbeatArgs {
    #[command(flatten)]
    pub common: PresenceCommonArgs,
    /// Session id.
    #[arg(long)]
    pub session: String,
    /// Display label. Empty keeps the stored label.
    #[arg(long, default_value = "")]
    pub label: String,
    /// Repository label. Empty keeps the stored repo.
    #[arg(long, default_value = "")]
    pub repo: String,
    /// Harness name. Empty keeps the stored harness.
    #[arg(long, default_value = "")]
    pub harness: String,
}

#[derive(Debug, Args)]
pub struct PresenceLeaveArgs {
    #[command(flatten)]
    pub common: PresenceCommonArgs,
    /// Session id.
    #[arg(long)]
    pub session: String,
}

#[derive(Debug, Args)]
pub struct PresenceListArgs {
    #[command(flatten)]
    pub common: PresenceCommonArgs,
    /// Mark this session as self and hide it unless --all is set.
    #[arg(long, default_value = "")]
    pub session: String,
    /// Include this session and sessions outside the online window.
    #[arg(long)]
    pub all: bool,
}

#[derive(Debug, Subcommand)]
pub enum WorkflowCommand {
    /// Inspect a static workflow plan without executing any steps.
    #[command(
        long_about = "Compile a workflow TOML file and its prompt files into the existing static plan. This does not resolve targets, render templates, load runtime configuration, call models, or create a run journal. The plan describes requested capabilities, not execution authorization."
    )]
    Plan(WorkflowPlanArgs),
    /// Run a workflow TOML file.
    Run(WorkflowRunArgs),
    /// Submit a workflow source bundle to the resident daemon.
    Submit(WorkflowSubmitArgs),
    /// Show one daemon-owned workflow task.
    Status(WorkflowStatusArgs),
    /// Request cancellation of one daemon-owned workflow task.
    Cancel(WorkflowCancelArgs),
    /// Resume a workflow run from its journal.
    Resume(WorkflowResumeArgs),
    /// Replay a journal-recorded all-success prefix into a new workflow run.
    Replay(WorkflowReplayArgs),
    /// List workflow journals.
    List(WorkflowListArgs),
}

#[derive(Debug, Subcommand)]
pub enum TaskCommand {
    /// List detached runs, most recent first.
    List(TaskListArgs),
    /// Show one detached run's status and recent log lines.
    Status(TaskStatusArgs),
    /// Terminate a detached run's process group.
    Cancel(TaskCancelArgs),
    /// Manage local work leases.
    #[command(
        subcommand,
        long_about = "Manage local work leases in the dispatch database. The default file is dispatch.db under the Vyane data directory; --db selects another file. This is not the detached-run task database. A live lease is renewed only by its holder. Heartbeat, handoff, and release require the current epoch."
    )]
    Lease(TaskLeaseCommand),
    /// Manage fixed-interval schedules.
    #[command(
        subcommand,
        long_about = "Manage fixed-interval schedules in the dispatch database. The default file is dispatch.db under the Vyane data directory; --db selects another file. This is not the detached-run task database. Zero and negative intervals are rejected. A schedule at its concurrency limit is not due again until a run finishes."
    )]
    Schedule(TaskScheduleCommand),
}

#[derive(Debug, Subcommand)]
pub enum SessionCommand {
    /// List redacted, revision-aware continuity sessions.
    List(SessionsArgs),
    /// Inspect one redacted continuity session.
    Inspect(SessionInspectArgs),
    /// Remove native harness continuity using revision-fenced compare-and-swap.
    ResetNative(SessionResetNativeArgs),
}

#[derive(Debug, Subcommand)]
pub enum DaemonCommand {
    /// Run the daemon in the foreground.
    Run(DaemonRunArgs),
    /// Start the daemon in a detached session and wait for readiness.
    Start(DaemonStartArgs),
    /// Verify the recorded daemon process and authenticated health endpoint.
    Status(DaemonStatusArgs),
    /// Gracefully stop the exact recorded daemon process.
    Stop,
}

#[derive(Debug, Args)]
pub struct TaskListArgs {
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct TaskStatusArgs {
    /// The detached run id.
    pub id: String,
    /// Print the captured answer (output.txt) instead of the status view.
    #[arg(long)]
    pub output: bool,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct TaskCancelArgs {
    /// The detached run id.
    pub id: String,
}

#[derive(Debug, Subcommand)]
pub enum TaskLeaseCommand {
    /// Claim a free lease or renew the caller's live lease.
    Claim(TaskLeaseClaimArgs),
    /// Extend a live lease for the current holder and epoch.
    Heartbeat(TaskLeaseHeartbeatArgs),
    /// Move a live lease to another holder.
    Handoff(TaskLeaseHandoffArgs),
    /// Release a lease held at this epoch.
    Release(TaskLeaseReleaseArgs),
    /// Clear leases that are expired at now.
    Expire(TaskLeaseExpireArgs),
}

#[derive(Debug, Subcommand)]
pub enum TaskScheduleCommand {
    /// Add one fixed-interval schedule.
    Add(TaskScheduleAddArgs),
    /// List schedules in the dispatch database.
    List(TaskScheduleListArgs),
    /// List schedules that are due and have room for a run.
    Due(TaskScheduleDueArgs),
    /// Record one due run and advance the next due time.
    Trigger(TaskScheduleTriggerArgs),
    /// Mark one in-flight schedule run finished.
    Finish(TaskScheduleFinishArgs),
}

#[derive(Debug, Args)]
pub struct DispatchStoreArgs {
    /// Dispatch SQLite file. Defaults to dispatch.db in the data directory.
    #[arg(long, value_name = "PATH")]
    pub db: Option<PathBuf>,
    /// Caller-selected storage scope. Not authenticated authority.
    #[arg(long, default_value = "local")]
    pub owner: String,
    /// Clock override as RFC3339. Defaults to the current UTC time.
    #[arg(long, value_name = "RFC3339")]
    pub now: Option<String>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct TaskLeaseClaimArgs {
    #[command(flatten)]
    pub common: DispatchStoreArgs,
    /// Work id.
    pub work_id: String,
    /// Lease holder id.
    #[arg(long)]
    pub holder: String,
    /// Lease duration in seconds, from 1 through seven days.
    #[arg(long, value_name = "SECS", allow_hyphen_values = true)]
    pub ttl_secs: i64,
}

#[derive(Debug, Args)]
pub struct TaskLeaseHeartbeatArgs {
    #[command(flatten)]
    pub common: DispatchStoreArgs,
    /// Work id.
    pub work_id: String,
    /// Lease holder id.
    #[arg(long)]
    pub holder: String,
    /// Current lease epoch.
    #[arg(long)]
    pub epoch: u64,
    /// Lease duration in seconds, from 1 through seven days.
    #[arg(long, value_name = "SECS", allow_hyphen_values = true)]
    pub ttl_secs: i64,
}

#[derive(Debug, Args)]
pub struct TaskLeaseHandoffArgs {
    #[command(flatten)]
    pub common: DispatchStoreArgs,
    /// Work id.
    pub work_id: String,
    /// Current holder.
    #[arg(long)]
    pub from: String,
    /// Current lease epoch.
    #[arg(long)]
    pub epoch: u64,
    /// Next holder.
    #[arg(long)]
    pub to: String,
    /// Short handoff note. The store redacts secret-like tokens.
    #[arg(long)]
    pub summary: String,
    /// Lease duration in seconds, from 1 through seven days.
    #[arg(long, value_name = "SECS", allow_hyphen_values = true)]
    pub ttl_secs: i64,
}

#[derive(Debug, Args)]
pub struct TaskLeaseReleaseArgs {
    #[command(flatten)]
    pub common: DispatchStoreArgs,
    /// Work id.
    pub work_id: String,
    /// Lease holder id.
    #[arg(long)]
    pub holder: String,
    /// Current lease epoch.
    #[arg(long)]
    pub epoch: u64,
}

#[derive(Debug, Args)]
pub struct TaskLeaseExpireArgs {
    #[command(flatten)]
    pub common: DispatchStoreArgs,
}

#[derive(Debug, Args)]
pub struct TaskScheduleAddArgs {
    #[command(flatten)]
    pub common: DispatchStoreArgs,
    /// Schedule id.
    pub id: String,
    /// Interval in seconds. Zero and negative values are rejected.
    #[arg(long, value_name = "SECS", allow_hyphen_values = true)]
    pub interval_secs: i64,
    /// First due time as RFC3339. Defaults to now.
    #[arg(long, value_name = "RFC3339")]
    pub first_due: Option<String>,
    /// Runs allowed in flight at once.
    #[arg(long, default_value_t = 1)]
    pub max_concurrency: u32,
    /// Create the schedule disabled.
    #[arg(long)]
    pub disabled: bool,
}

#[derive(Debug, Args)]
pub struct TaskScheduleListArgs {
    #[command(flatten)]
    pub common: DispatchStoreArgs,
}

#[derive(Debug, Args)]
pub struct TaskScheduleDueArgs {
    #[command(flatten)]
    pub common: DispatchStoreArgs,
    /// Maximum number of due schedules to return.
    #[arg(long, default_value_t = 100)]
    pub limit: u64,
}

#[derive(Debug, Args)]
pub struct TaskScheduleTriggerArgs {
    #[command(flatten)]
    pub common: DispatchStoreArgs,
    /// Schedule id.
    pub id: String,
    /// Expected schedule revision.
    #[arg(long)]
    pub revision: u64,
}

#[derive(Debug, Args)]
pub struct TaskScheduleFinishArgs {
    #[command(flatten)]
    pub common: DispatchStoreArgs,
    /// Schedule id.
    pub id: String,
}

#[derive(Debug, Args)]
pub struct WorkerArgs {
    /// The detached run id whose job spec to execute.
    pub id: String,
}

#[derive(Debug, Args)]
pub struct ServeArgs {
    /// Loopback listen address. Non-loopback addresses are rejected.
    #[arg(long, default_value = "127.0.0.1:9721")]
    pub addr: String,
    /// Optional rules manifest YAML file to prepend to each task's system prompt; falls back to `VYANE_RULES_MANIFEST`. Omitted or empty means no manifest is read.
    #[arg(long, value_name = "PATH")]
    pub rules_manifest: Option<PathBuf>,
    /// Optional rule selection target for `--rules-manifest` / `VYANE_RULES_MANIFEST`; defaults to `default`.
    #[arg(long, value_name = "TARGET")]
    pub rules_target: Option<String>,
    /// Enable signed webhook intake at `POST /v1/webhooks/{source}`, reading the shared HMAC secret (at least 32 bytes) from the named environment variable. The secret itself is never passed on the command line.
    #[arg(long, value_name = "ENV_VAR")]
    pub webhook_secret_env: Option<String>,
}

#[derive(Debug, Args)]
pub struct DaemonRunArgs {
    /// Loopback listen address. Port 0 selects an ephemeral port.
    #[arg(long, default_value = "127.0.0.1:9722")]
    pub addr: String,
    #[command(flatten)]
    pub goals: DaemonGoalArgs,
}

#[derive(Debug, Args)]
pub struct DaemonStartArgs {
    /// Loopback listen address. Port 0 selects an ephemeral port.
    #[arg(long, default_value = "127.0.0.1:9722")]
    pub addr: String,
    #[command(flatten)]
    pub goals: DaemonGoalArgs,
}

#[derive(Debug, Clone, Args)]
pub struct DaemonGoalArgs {
    /// Opt in to bounded resident pursuit of local goals.
    #[arg(
        long,
        requires_all = ["goal_target", "goal_workdir"]
    )]
    pub goal_auto_pursue: bool,
    /// Target used for each fresh automatic pursuit segment.
    #[arg(long, value_name = "TARGET", requires = "goal_auto_pursue")]
    pub goal_target: Option<String>,
    /// Canonical workdir shared by automatic verifier commands and segments.
    #[arg(long, value_name = "PATH", requires = "goal_auto_pursue")]
    pub goal_workdir: Option<PathBuf>,
    /// Workspace permission for each fresh automatic pursuit segment.
    #[arg(
        long,
        value_enum,
        default_value_t = SandboxArg::ReadOnly,
        requires = "goal_auto_pursue"
    )]
    pub goal_sandbox: SandboxArg,
    /// Overall budget for one automatic pursuit invocation, in seconds.
    #[arg(long, default_value_t = 3600, value_parser = clap::value_parser!(u64).range(1..=vyane_goal::MAX_PURSUIT_TIMEOUT.as_secs()), requires = "goal_auto_pursue")]
    pub goal_overall_timeout_seconds: u64,
    /// Runtime budget per fresh automatic segment, in seconds.
    #[arg(long, default_value_t = 900, value_parser = clap::value_parser!(u64).range(1..=vyane_goal::MAX_SEGMENT_TIMEOUT.as_secs()), requires = "goal_auto_pursue")]
    pub goal_segment_timeout_seconds: u64,
    /// Runtime budget per automatic acceptance command, in seconds.
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..=300), requires = "goal_auto_pursue")]
    pub goal_verifier_timeout_seconds: u64,
    /// Maximum lifetime fresh segments for one goal.
    #[arg(long, default_value_t = 6, value_parser = clap::value_parser!(u16).range(1..=i64::from(vyane_goal::MAX_PURSUIT_SEGMENTS)), requires = "goal_auto_pursue")]
    pub goal_max_segments: u16,
    /// Pause after this many consecutive verifier/runtime failures.
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u16).range(1..=i64::from(vyane_goal::MAX_PURSUIT_FAILURES)), requires = "goal_auto_pursue")]
    pub goal_max_failures: u16,
    /// Delay between idle scans for eligible goals, in milliseconds.
    #[arg(long, default_value_t = 1000, value_parser = clap::value_parser!(u64).range(50..=60_000), requires = "goal_auto_pursue")]
    pub goal_poll_millis: u64,
}

#[derive(Debug, Args)]
pub struct DaemonStatusArgs {
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct DispatchArgs {
    /// Task text to submit.
    pub task: String,
    /// Target profile, provider/model pair, or `auto`. Use `profile:auto` to
    /// select a profile literally named `auto`.
    #[arg(long, value_name = "TARGET")]
    pub target: String,
    /// Working directory for harness runs.
    #[arg(long, value_name = "PATH")]
    pub workdir: Option<PathBuf>,
    /// Workspace permission level for harness runs.
    #[arg(long, value_enum, default_value_t = SandboxArg::ReadOnly)]
    pub sandbox: SandboxArg,
    /// Continue or create a logical session id.
    #[arg(long, value_name = "ID")]
    pub session: Option<String>,
    /// Resume a native harness session by the id an earlier run reported
    /// (`native_session_id`). Single read-only target on claude-code,
    /// codex-cli, cursor-cli or grok-build only. Cannot be combined with
    /// `--session`, `--detach` or `--target auto`.
    #[arg(long, value_name = "NATIVE_ID", conflicts_with_all = ["session", "detach"])]
    pub resume: Option<String>,
    /// System prompt for direct HTTP, appended instructions for harnesses.
    #[arg(long, value_name = "TEXT")]
    pub system: Option<String>,
    /// Optional rules manifest YAML file to prepend to the task's system prompt; falls back to `VYANE_RULES_MANIFEST`. Omitted or empty means no manifest is read.
    #[arg(long, value_name = "PATH")]
    pub rules_manifest: Option<PathBuf>,
    /// Optional rule selection target for `--rules-manifest` / `VYANE_RULES_MANIFEST`; defaults to the resolved dispatch target.
    #[arg(long, value_name = "TARGET")]
    pub rules_target: Option<String>,
    /// Attempt timeout in seconds; absent means no timeout.
    #[arg(long, value_name = "SECS")]
    pub timeout: Option<u64>,
    /// Label to store on the run record; repeatable as key=value. Router output
    /// fields such as routing.provider and routing.effort are reserved.
    #[arg(long, value_name = "k=v")]
    pub label: Vec<String>,
    /// For `--target auto`, prohibit frontier-tier routing.
    #[arg(long)]
    pub no_frontier: bool,
    /// For `--target auto`, read a local quota snapshot and skip a busy
    /// subscription when a freer one is usable. When omitted, the file is
    /// `$XDG_STATE_HOME/aios/quota-snapshot.json`, or
    /// `~/.local/state/aios/quota-snapshot.json` if that variable is unset or
    /// empty. Named targets do not open the file. A missing or unreadable
    /// snapshot keeps the unfiltered route.
    #[arg(long, value_name = "PATH")]
    pub quota_snapshot: Option<PathBuf>,
    /// Opt in to dispatching a single explicitly named target whose harness is
    /// explicit-only (`opencode`, `cursor-cli`, `grok-build`, `kimi-code`,
    /// `codebuddy`, `agy`). Rejected for `--target auto`, failover chains, and
    /// `--detach`. With `--stream` or `--events`, harnesses that cannot stream
    /// run without deltas.
    #[arg(long)]
    pub allow_explicit_harness: bool,
    /// Run in the background: spawn a detached worker, print its id, and exit
    /// without waiting. Inspect it later with `vyane task`.
    #[arg(long)]
    pub detach: bool,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
    /// Stream deltas to stdout as they arrive for one direct-HTTP or CLI-harness
    /// target; falls back to non-streaming for sessions or failover chains.
    #[arg(long)]
    pub stream: bool,
    /// Print machine-readable events, one JSON object per stdout line
    /// (`vyane-dispatch-events.v1`): start, text and reasoning deltas, tool
    /// use, usage, then one result or error. Streams when the target can, and
    /// otherwise still prints start and the final event. Cannot be combined
    /// with `--json` or `--detach`.
    #[arg(long, value_enum, value_name = "FORMAT", conflicts_with_all = ["json", "detach"])]
    pub events: Option<EventsFormat>,
}

/// Machine-readable event formats for `vyane dispatch --events`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum EventsFormat {
    /// Newline-delimited JSON: one event object per line.
    Ndjson,
}

#[derive(Debug, Args)]
pub struct BroadcastArgs {
    /// Task text to submit to each target.
    pub task: String,
    /// Comma-separated target list; each target is a profile or provider/model.
    #[arg(long, value_name = "a,b,c")]
    pub targets: String,
    /// Working directory for harness runs.
    #[arg(long, value_name = "PATH")]
    pub workdir: Option<PathBuf>,
    /// Workspace permission level for harness runs.
    #[arg(long, value_enum, default_value_t = SandboxArg::ReadOnly)]
    pub sandbox: SandboxArg,
    /// System prompt for direct HTTP, appended instructions for harnesses.
    #[arg(long, value_name = "TEXT")]
    pub system: Option<String>,
    /// Optional rules manifest YAML file to prepend to each target's system prompt; falls back to `VYANE_RULES_MANIFEST`. Omitted or empty means no manifest is read.
    #[arg(long, value_name = "PATH")]
    pub rules_manifest: Option<PathBuf>,
    /// Optional rule selection target for `--rules-manifest` / `VYANE_RULES_MANIFEST`; defaults to `default`.
    #[arg(long, value_name = "TARGET")]
    pub rules_target: Option<String>,
    /// Attempt timeout in seconds; absent means no timeout.
    #[arg(long, value_name = "SECS")]
    pub timeout: Option<u64>,
    /// Label to store on each run record; repeatable as key=value.
    #[arg(long, value_name = "k=v")]
    pub label: Vec<String>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
    /// Compare successful answers using lexical statistics (at most 64 targets).
    #[arg(long)]
    pub compare: bool,
}

/// Arguments for `vyane roundtable`.
#[derive(Debug, Args)]
pub struct RoundtableArgs {
    /// Topic or prompt posed to every participant. It is not stored or printed.
    #[arg(value_name = "TOPIC")]
    pub topic: String,

    /// Participant `id=provider/model` or `id=provider/model@role`. Repeatable.
    #[arg(long, visible_alias = "providers", value_name = "SPEC")]
    pub participants: Vec<String>,

    /// Rounds to allow, from 1 through 8.
    #[arg(long, value_name = "N", default_value_t = 1)]
    pub max_rounds: u32,

    /// Support votes required. Omitted means every participant.
    #[arg(long, visible_alias = "threshold", value_name = "N")]
    pub quorum: Option<u32>,

    /// Local ballot `id=stance:reason`. Repeatable in turn order. Does not call a model or open runtime storage.
    #[arg(long, value_name = "SPEC")]
    pub ballot: Vec<String>,

    /// Emit one vyane-roundtable.v1 JSON document.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ExportFormat {
    Csv,
    Json,
    Md,
}

#[derive(Debug, Args)]
pub struct ExportArgs {
    /// Output format.
    #[arg(short = 'f', long, value_enum, default_value = "csv")]
    pub format: ExportFormat,
    /// Only runs started in the last N hours; 0 means no hour cutoff.
    #[arg(
        long,
        value_name = "N",
        allow_negative_numbers = true,
        value_parser = parse_export_hours,
        default_value_t = 0.0
    )]
    pub hours: f64,
    /// Filter by provider id.
    #[arg(long, value_name = "PROVIDER")]
    pub provider: Option<String>,
    /// Maximum number of matching records to export; zero writes an empty report.
    #[arg(short = 'n', long, default_value_t = 1000)]
    pub limit: usize,
    /// Write the report to this file instead of stdout.
    #[arg(short = 'o', long, value_name = "PATH")]
    pub output: Option<PathBuf>,
}

fn parse_export_hours(raw: &str) -> Result<f64, String> {
    let hours: f64 = raw
        .parse()
        .map_err(|_| "hours must be a finite number greater than or equal to 0".to_owned())?;
    if !hours.is_finite() || hours < 0.0 {
        return Err("hours must be a finite number greater than or equal to 0".to_owned());
    }
    Ok(hours)
}

#[derive(Debug, Args)]
pub struct HistoryArgs {
    /// Count all matching runs by provider and status, instead of listing them.
    #[arg(long, conflicts_with = "limit")]
    pub stats: bool,
    /// Group all matching runs and report success, failover, duration, tokens, cost and rating.
    #[arg(
        long,
        conflicts_with_all = ["stats", "limit", "session", "labels"]
    )]
    pub outcomes: bool,
    /// Outcome grouping: 1-4 distinct dimensions from provider, protocol, harness, model, effort, profile, status (default: provider,harness,model,effort).
    #[arg(long = "group-by", value_name = "DIM,...", requires = "outcomes")]
    pub group_by: Option<String>,
    /// Count machine (auto:<rule>) ratings when a run has no human rating.
    #[arg(long, requires = "outcomes")]
    pub include_auto_ratings: bool,
    /// Maximum number of records to show; zero returns no records.
    #[arg(long, default_value_t = 20)]
    pub limit: usize,
    /// Filter by run status: success, error, timeout, or cancelled.
    #[arg(long, value_name = "STATUS")]
    pub status: Option<String>,
    /// Filter by provider id.
    #[arg(long, value_name = "PROVIDER")]
    pub provider: Option<String>,
    /// Include runs started at or after this RFC 3339 timestamp (with timezone).
    #[arg(long, value_name = "TIMESTAMP")]
    pub since: Option<chrono::DateTime<chrono::Utc>>,
    /// Include runs started at or before this RFC 3339 timestamp (with timezone).
    #[arg(long, value_name = "TIMESTAMP")]
    pub until: Option<chrono::DateTime<chrono::Utc>>,
    /// Exact session id in the existing local owner's records (local CLI only).
    #[arg(long, value_name = "SESSION", value_parser = clap::builder::NonEmptyStringValueParser::new())]
    pub session: Option<String>,
    /// Exact label KEY=VALUE; repeat for AND matching (local CLI only).
    #[arg(long = "label", value_name = "KEY=VALUE")]
    pub labels: Vec<String>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
    /// Read monthly history-archive files together with the live ledger.
    #[arg(long, conflicts_with = "outcomes")]
    pub include_archives: bool,
    /// Show read-only unit-price provenance for each listed run.
    #[arg(long, conflicts_with_all = ["stats", "outcomes"])]
    pub provenance: bool,
}

#[derive(Debug, Args)]
pub struct SessionsArgs {
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct SessionInspectArgs {
    /// Logical continuity session id.
    pub id: String,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct SessionResetNativeArgs {
    /// Logical continuity session id.
    pub id: String,
    /// Exact revision returned by `session inspect` or `session list`.
    #[arg(long, value_name = "REVISION")]
    pub expected_revision: u64,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct WorkflowPlanArgs {
    /// Workflow TOML file to inspect; prompt files are relative to this file.
    pub file: PathBuf,
    /// Emit the full plan payload, including prompts, system text, and workdirs.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct WorkflowRunArgs {
    /// Workflow TOML file to run.
    pub file: PathBuf,
    /// Workflow variable; repeatable as key=value.
    #[arg(long = "var", value_name = "k=v")]
    pub vars: Vec<String>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct WorkflowSubmitArgs {
    /// Workflow TOML file whose bounded sources are sent to the daemon.
    pub file: PathBuf,
    /// Canonical lowercase UUIDv7 to reuse for an idempotent retry.
    #[arg(long, value_name = "UUIDV7")]
    pub id: Option<WorkflowRunId>,
    /// Workflow variable; repeatable as key=value.
    #[arg(long = "var", value_name = "k=v")]
    pub vars: Vec<String>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct WorkflowStatusArgs {
    /// Canonical lowercase UUIDv7 workflow id.
    pub wf_run_id: WorkflowRunId,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct WorkflowCancelArgs {
    /// Canonical lowercase UUIDv7 workflow id.
    pub wf_run_id: WorkflowRunId,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct WorkflowResumeArgs {
    /// Workflow run id to resume.
    pub wf_run_id: String,
    /// Workflow TOML file used by the original run.
    #[arg(long, value_name = "FILE")]
    pub file: PathBuf,
    /// Workflow variables are loaded from the journal on resume; passing this is an error.
    #[arg(long = "var", value_name = "k=v")]
    pub vars: Vec<String>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct WorkflowReplayArgs {
    /// Prior canonical UUIDv7 workflow run to replay.
    pub source_wf_run_id: WorkflowRunId,
    /// Workflow TOML file used by the source run.
    #[arg(long, value_name = "FILE")]
    pub file: PathBuf,
    /// Canonical UUIDv7 for the new run; generated when omitted.
    #[arg(long, value_name = "UUIDV7")]
    pub id: Option<WorkflowRunId>,
    /// Workflow variables are loaded from the source journal; passing this is an error.
    #[arg(long = "var", value_name = "k=v")]
    pub vars: Vec<String>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct WorkflowListArgs {
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

/// Arguments for the built-in review pipeline.
#[derive(Debug, Args)]
pub struct ReviewArgs {
    /// Task / prompt text to implement and review.
    pub task: String,
    /// Target profile for the implementation step.
    #[arg(long, value_name = "TARGET")]
    pub implementer: String,
    /// Comma-separated reviewer target profiles (e.g. "opus,gpt,sonnet").
    #[arg(long, value_name = "a,b,c")]
    pub reviewers: String,
    /// Target profile for the synthesis step.
    #[arg(long, value_name = "TARGET")]
    pub synthesizer: String,
    /// Working directory for harness runs.
    #[arg(long, value_name = "PATH")]
    pub workdir: Option<PathBuf>,
    /// Per-attempt timeout in seconds.
    #[arg(long, value_name = "SECS")]
    pub timeout_secs: Option<u64>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

/// Arguments for the `vyane route` dry-run command.
#[derive(Debug, Args)]
pub struct RouteArgs {
    /// Task text to analyze.
    pub task: String,
    /// Override the routing stage (e.g. "plan", "review", "architecture").
    #[arg(long, value_name = "STAGE")]
    pub stage: Option<String>,
    /// Override the tier directly: economy, mainline, or frontier.
    #[arg(long, value_name = "TIER")]
    pub tier: Option<String>,
    /// Extra tags beyond what's inferred from the task text (comma-separated).
    #[arg(long, value_name = "a,b,c")]
    pub tags: Option<String>,
    /// Restrict routing to these profile names only (comma-separated).
    #[arg(long, value_name = "a,b,c")]
    pub candidates: Option<String>,
    /// Number of changed files (routing signal).
    #[arg(long, value_name = "N")]
    pub changed_files: Option<usize>,
    /// Number of cross-file dependency edges (routing signal).
    #[arg(long, value_name = "N")]
    pub dependency_edges: Option<usize>,
    /// Retry count — how many times this task has been retried (routing signal).
    #[arg(long, value_name = "N")]
    pub retry_count: Option<usize>,
    /// Prohibit frontier-tier routing.
    #[arg(long)]
    pub no_frontier: bool,
    /// Read a local quota snapshot and skip a busy subscription when a freer
    /// one is usable. When omitted, the file is
    /// `$XDG_STATE_HOME/aios/quota-snapshot.json`, or
    /// `~/.local/state/aios/quota-snapshot.json` if that variable is unset or
    /// empty. A missing or unreadable snapshot keeps the unfiltered route.
    #[arg(long, value_name = "PATH")]
    pub quota_snapshot: Option<PathBuf>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

/// Arguments for `vyane quota-snapshot`.
#[derive(Debug, Args)]
pub struct QuotaSnapshotArgs {
    /// Snapshot file. When omitted, the file is
    /// `$XDG_STATE_HOME/aios/quota-snapshot.json`, or
    /// `~/.local/state/aios/quota-snapshot.json` if that variable is unset or
    /// empty.
    #[arg(value_name = "PATH")]
    pub path: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
pub enum QuotaCommand {
    /// Validate configured subscription fees and optionally allocate over a recent window (read-only).
    Fee(QuotaFeeArgs),
    /// Summarize local quota samples and API-equivalent window estimates (read-only).
    Equiv(QuotaEquivArgs),
}

#[derive(Debug, Args)]
pub struct QuotaFeeArgs {
    /// Subscription fee JSON file (list of records or object with `subscriptions` list).
    #[arg(long, value_name = "PATH")]
    pub file: PathBuf,
    /// Optional positive window duration in hours ending now for pro-rata allocation.
    #[arg(long, value_name = "HOURS", allow_negative_numbers = true)]
    pub window_hours: Option<f64>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Args)]
pub struct QuotaEquivArgs {
    /// Local quota samples JSONL file.
    #[arg(long, value_name = "PATH")]
    pub samples: PathBuf,
    /// Optional priced call records JSONL file.
    #[arg(long, value_name = "PATH")]
    pub calls: Option<PathBuf>,
    /// Provider exclusion cutoff as `<provider>=<RFC3339 with timezone>` or `none`; repeatable.
    #[arg(long = "exclude", value_name = "PROVIDER=ISO8601|none")]
    pub exclude: Vec<String>,
    /// Emit machine-readable JSON.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum SandboxArg {
    ReadOnly,
    Write,
    Full,
}

impl std::fmt::Display for SandboxArg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(Sandbox::from(*self).as_str())
    }
}

impl From<SandboxArg> for Sandbox {
    fn from(value: SandboxArg) -> Self {
        match value {
            SandboxArg::ReadOnly => Sandbox::ReadOnly,
            SandboxArg::Write => Sandbox::Write,
            SandboxArg::Full => Sandbox::Full,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::path::Path;

    use super::*;

    const RUN_ID: &str = "01890f3e-7b7c-7cc2-98d2-3f9a2b6c7d8e";

    #[test]
    fn sandbox_arg_display_uses_domain_sandbox_tokens() {
        assert_eq!(SandboxArg::ReadOnly.to_string(), "read-only");
        assert_eq!(SandboxArg::Write.to_string(), Sandbox::Write.as_str());
        assert_eq!(SandboxArg::Full.to_string(), "full");
    }

    #[test]
    fn goal_status_arg_display_uses_domain_goal_status_tokens() {
        assert_eq!(GoalStatusArg::Queued.to_string(), "queued");
        assert_eq!(
            GoalStatusArg::InProgress.to_string(),
            GoalStatus::InProgress.as_str()
        );
        assert_eq!(GoalStatusArg::InProgress.to_string(), "in_progress");
        assert_eq!(GoalStatusArg::Completed.to_string(), "completed");
    }

    #[test]
    fn goal_decision_and_signal_arg_display_use_domain_tokens() {
        assert_eq!(GoalTakeoverDecisionArg::Approve.to_string(), "approve");
        assert_eq!(
            GoalTakeoverDecisionArg::Reject.to_string(),
            TakeoverDecision::Reject.as_str()
        );
        assert_eq!(
            GoalContinuitySignalArg::QuotaReset.to_string(),
            "quota_reset"
        );
        assert_eq!(
            GoalContinuitySignalArg::ReviewChecksPassed.to_string(),
            GoalContinuitySignalKind::ReviewChecksPassed.as_str()
        );
    }

    #[test]
    fn workflow_daemon_commands_parse_the_expected_surface() {
        let submit = Cli::try_parse_from([
            "vyane",
            "workflow",
            "submit",
            "workflow.toml",
            "--id",
            RUN_ID,
            "--var",
            "topic=rust",
            "--json",
        ])
        .unwrap();
        let Command::Workflow(WorkflowCommand::Submit(args)) = submit.command else {
            panic!("expected workflow submit");
        };
        assert_eq!(args.file, PathBuf::from("workflow.toml"));
        assert_eq!(args.id.as_ref().map(WorkflowRunId::as_str), Some(RUN_ID));
        assert_eq!(args.vars, ["topic=rust"]);
        assert!(args.json);

        for command in ["status", "cancel"] {
            assert!(Cli::try_parse_from(["vyane", "workflow", command, RUN_ID, "--json"]).is_ok());
        }
    }

    #[test]
    fn workflow_daemon_ids_are_validated_by_clap() {
        for invalid in [
            "../../not-a-run-id",
            "550e8400-e29b-41d4-a716-446655440000",
            "01890F3E-7B7C-7CC2-98D2-3F9A2B6C7D8E",
        ] {
            assert!(
                Cli::try_parse_from([
                    "vyane",
                    "workflow",
                    "submit",
                    "workflow.toml",
                    "--id",
                    invalid,
                ])
                .is_err()
            );
        }

        for command in ["status", "cancel"] {
            assert!(
                Cli::try_parse_from(["vyane", "workflow", command, "../../not-a-run-id"]).is_err()
            );
            assert!(
                Cli::try_parse_from([
                    "vyane",
                    "workflow",
                    command,
                    "550e8400-e29b-41d4-a716-446655440000"
                ])
                .is_err()
            );
            assert!(
                Cli::try_parse_from([
                    "vyane",
                    "workflow",
                    command,
                    "01890F3E-7B7C-7CC2-98D2-3F9A2B6C7D8E"
                ])
                .is_err()
            );
        }
    }

    #[test]
    fn session_control_surface_is_narrow_and_revision_fenced() {
        let legacy = Cli::try_parse_from(["vyane", "sessions", "--json"]).unwrap();
        let Command::Sessions(args) = legacy.command else {
            panic!("expected legacy sessions command");
        };
        assert!(args.json);

        let list = Cli::try_parse_from(["vyane", "session", "list", "--json"]).unwrap();
        let Command::Session(SessionCommand::List(args)) = list.command else {
            panic!("expected session list");
        };
        assert!(args.json);

        let inspect =
            Cli::try_parse_from(["vyane", "session", "inspect", "logical", "--json"]).unwrap();
        let Command::Session(SessionCommand::Inspect(args)) = inspect.command else {
            panic!("expected session inspect");
        };
        assert_eq!(args.id, "logical");
        assert!(args.json);

        let reset = Cli::try_parse_from([
            "vyane",
            "session",
            "reset-native",
            "logical",
            "--expected-revision",
            "7",
            "--json",
        ])
        .unwrap();
        let Command::Session(SessionCommand::ResetNative(args)) = reset.command else {
            panic!("expected session reset-native");
        };
        assert_eq!(args.id, "logical");
        assert_eq!(args.expected_revision, 7);
        assert!(args.json);

        assert!(Cli::try_parse_from(["vyane", "session", "reset-native", "logical"]).is_err());
        for forbidden in ["--owner", "--native-id", "--domain", "--digest"] {
            assert!(
                Cli::try_parse_from([
                    "vyane",
                    "session",
                    "reset-native",
                    "logical",
                    "--expected-revision",
                    "7",
                    forbidden,
                    "value",
                ])
                .is_err(),
                "forbidden option {forbidden} parsed"
            );
        }
        assert!(
            Cli::try_parse_from([
                "vyane",
                "session",
                "reset-native",
                "logical",
                "--expected-revision",
                "7",
                "--force",
            ])
            .is_err()
        );
    }

    #[test]
    fn daemon_goal_pursuit_is_explicit_and_bounded_at_parse_time() {
        assert!(Cli::try_parse_from(["vyane", "daemon", "run"]).is_ok());
        assert!(Cli::try_parse_from(["vyane", "daemon", "run", "--goal-auto-pursue"]).is_err());
        assert!(
            Cli::try_parse_from([
                "vyane",
                "daemon",
                "run",
                "--goal-target",
                "builder",
                "--goal-workdir",
                ".",
            ])
            .is_err()
        );

        for mode in ["run", "start"] {
            let parsed = Cli::try_parse_from([
                "vyane",
                "daemon",
                mode,
                "--goal-auto-pursue",
                "--goal-target",
                "builder",
                "--goal-workdir",
                ".",
                "--goal-sandbox",
                "read-only",
                "--goal-max-segments",
                "3",
                "--goal-poll-millis",
                "50",
            ])
            .unwrap();
            let goals = match parsed.command {
                Command::Daemon(DaemonCommand::Run(args)) => args.goals,
                Command::Daemon(DaemonCommand::Start(args)) => args.goals,
                _ => panic!("expected daemon command"),
            };
            assert!(goals.goal_auto_pursue);
            assert_eq!(goals.goal_target.as_deref(), Some("builder"));
            assert_eq!(goals.goal_workdir.as_deref(), Some(Path::new(".")));
            assert_eq!(goals.goal_max_segments, 3);
            assert_eq!(goals.goal_poll_millis, 50);
        }

        for (flag, value) in [
            ("--goal-overall-timeout-seconds", "0"),
            ("--goal-segment-timeout-seconds", "0"),
            ("--goal-verifier-timeout-seconds", "301"),
            ("--goal-max-segments", "0"),
            ("--goal-max-failures", "0"),
            ("--goal-poll-millis", "49"),
        ] {
            let argv = vec![
                "vyane",
                "daemon",
                "run",
                "--goal-auto-pursue",
                "--goal-target",
                "builder",
                "--goal-workdir",
                ".",
                flag,
                value,
            ];
            assert!(
                Cli::try_parse_from(argv).is_err(),
                "{flag} accepted {value}"
            );
        }
    }

    #[test]
    fn clean_defaults_to_all_and_rejects_unknown_targets() {
        let parsed = Cli::try_parse_from(["vyane", "clean"]).unwrap();
        let Command::Clean(args) = parsed.command else {
            panic!("expected clean");
        };
        assert_eq!(args.what, CleanWhat::All);
        assert!(!args.yes);
        assert!(!args.dry_run);

        let parsed =
            Cli::try_parse_from(["vyane", "clean", "--yes", "history", "--dry-run"]).unwrap();
        let Command::Clean(args) = parsed.command else {
            panic!("expected clean");
        };
        assert_eq!(args.what, CleanWhat::History);
        assert!(args.yes);
        assert!(args.dry_run);

        let parsed = Cli::try_parse_from(["vyane", "clean", "feedback", "--yes"]).unwrap();
        let Command::Clean(args) = parsed.command else {
            panic!("expected clean");
        };
        assert_eq!(args.what, CleanWhat::Feedback);

        for unknown in ["audit", "status", "benchmark", "AUDIT", "sessions"] {
            assert!(
                Cli::try_parse_from(["vyane", "clean", unknown]).is_err(),
                "{unknown} was accepted"
            );
        }
    }

    #[test]
    fn archive_defaults_to_the_rotation_cap_and_parses_a_zero_cap() {
        let parsed = Cli::try_parse_from(["vyane", "archive"]).unwrap();
        let Command::Archive(args) = parsed.command else {
            panic!("expected archive");
        };
        assert!(!args.dry_run);
        assert!(!args.json);
        assert_eq!(args.max_bytes, vyane_ledger::ROTATE_MAX_BYTES);

        let parsed = Cli::try_parse_from([
            "vyane",
            "archive",
            "--dry-run",
            "--json",
            "--max-bytes",
            "1",
        ])
        .unwrap();
        let Command::Archive(args) = parsed.command else {
            panic!("expected archive");
        };
        assert!(args.dry_run);
        assert!(args.json);
        assert_eq!(args.max_bytes, 1);

        let parsed = Cli::try_parse_from(["vyane", "archive", "--max-bytes", "0"]).unwrap();
        let Command::Archive(args) = parsed.command else {
            panic!("expected archive");
        };
        assert_eq!(args.max_bytes, 0);

        assert!(Cli::try_parse_from(["vyane", "archive", "--max-bytes", "-1"]).is_err());
        assert!(Cli::try_parse_from(["vyane", "archive", "--max-bytes", "nope"]).is_err());
    }

    #[test]
    fn mcp_smoke_parser_defaults_and_overrides() {
        let parsed = Cli::try_parse_from(["vyane", "mcp-smoke"]).unwrap();
        let Command::McpSmoke(args) = parsed.command else {
            panic!("expected mcp-smoke");
        };
        assert_eq!(args.timeout, 10.0);
        assert_eq!(args.tool_limit, 13);
        assert!(!args.json);

        let parsed = Cli::try_parse_from([
            "vyane",
            "mcp-smoke",
            "--timeout",
            "3.5",
            "--tool-limit",
            "2",
            "--json",
        ])
        .unwrap();
        let Command::McpSmoke(args) = parsed.command else {
            panic!("expected mcp-smoke");
        };
        assert_eq!(args.timeout, 3.5);
        assert_eq!(args.tool_limit, 2);
        assert!(args.json);

        let parsed = Cli::try_parse_from([
            "vyane",
            "mcp-smoke",
            "--timeout",
            "-0.5",
            "--tool-limit",
            "-3",
        ])
        .unwrap();
        let Command::McpSmoke(args) = parsed.command else {
            panic!("expected mcp-smoke");
        };
        assert_eq!(args.timeout, -0.5);
        assert_eq!(args.tool_limit, -3);

        assert!(Cli::try_parse_from(["vyane", "mcp-smoke", "--timeout", "fast"]).is_err());
        assert!(Cli::try_parse_from(["vyane", "mcp-smoke", "--tool-limit", "1.5"]).is_err());
    }

    #[test]
    fn mcp_parser_defaults_to_stdio_and_gates_http_flags() {
        let stdio = Cli::try_parse_from(["vyane", "mcp"]).unwrap();
        let Command::Mcp(args) = stdio.command else {
            panic!("expected mcp");
        };
        assert_eq!(args.http, None);
        assert_eq!(args.bearer_env, None);
        assert_eq!(args.http_path, None);

        assert!(Cli::try_parse_from(["vyane", "mcp", "--bearer-env", "TOKEN_ENV"]).is_err());
        assert!(Cli::try_parse_from(["vyane", "mcp", "--http-path", "/mcp"]).is_err());
        assert!(
            Cli::try_parse_from(["vyane", "mcp", "--http", "127.0.0.1:0", "--bearer", "raw"])
                .is_err()
        );

        let http = Cli::try_parse_from([
            "vyane",
            "mcp",
            "--http",
            "127.0.0.1:0",
            "--bearer-env",
            "VYANE_MCP_TOKEN",
            "--http-path",
            "/custom",
        ])
        .unwrap();
        let Command::Mcp(args) = http.command else {
            panic!("expected mcp");
        };
        assert_eq!(args.http.as_deref(), Some("127.0.0.1:0"));
        assert_eq!(args.bearer_env.as_deref(), Some("VYANE_MCP_TOKEN"));
        assert_eq!(args.http_path.as_deref(), Some("/custom"));
    }

    #[test]
    fn rules_manifest_flags_parse_on_dispatch_broadcast_and_serve() {
        let dispatch = Cli::try_parse_from([
            "vyane",
            "dispatch",
            "--target",
            "review",
            "--rules-manifest",
            "rules.yaml",
            "--rules-target",
            "worker",
            "hello",
        ])
        .unwrap();
        let Command::Dispatch(args) = dispatch.command else {
            panic!("expected dispatch");
        };
        assert_eq!(
            args.rules_manifest.as_deref(),
            Some(Path::new("rules.yaml"))
        );
        assert_eq!(args.rules_target.as_deref(), Some("worker"));

        let broadcast = Cli::try_parse_from([
            "vyane",
            "broadcast",
            "--targets",
            "a,b",
            "--rules-manifest",
            "rules.yaml",
            "--rules-target",
            "worker",
            "hello",
        ])
        .unwrap();
        let Command::Broadcast(args) = broadcast.command else {
            panic!("expected broadcast");
        };
        assert_eq!(
            args.rules_manifest.as_deref(),
            Some(Path::new("rules.yaml"))
        );
        assert_eq!(args.rules_target.as_deref(), Some("worker"));

        let serve = Cli::try_parse_from([
            "vyane",
            "serve",
            "--rules-manifest",
            "rules.yaml",
            "--rules-target",
            "worker",
        ])
        .unwrap();
        let Command::Serve(args) = serve.command else {
            panic!("expected serve");
        };
        assert_eq!(
            args.rules_manifest.as_deref(),
            Some(Path::new("rules.yaml"))
        );
        assert_eq!(args.rules_target.as_deref(), Some("worker"));
    }

    #[test]
    fn a2a_http_parser_accepts_bearer_env_and_discards_raw_tokens() {
        let canary = "raw-token-canary-9f3a";
        let discover = Cli::try_parse_from([
            "vyane",
            "a2a",
            "discover",
            "--url",
            "http://127.0.0.1:9/",
            "--bearer-env",
            "VYANE_A2A_TOKEN",
            "--allow-host",
            "agent.example",
            "--timeout-seconds",
            "5",
            "--json",
            "--bearer",
            canary,
        ])
        .unwrap();
        let Command::A2a(A2aCommand::Discover(args)) = discover.command else {
            panic!("expected a2a discover");
        };
        assert_eq!(args.url, "http://127.0.0.1:9/");
        assert_eq!(args.auth.bearer_env, "VYANE_A2A_TOKEN");
        assert_eq!(args.auth.allow_host, vec!["agent.example".to_string()]);
        assert_eq!(args.auth.timeout_seconds, 5);
        assert!(args.auth.json);
        assert_eq!(args.auth.raw_bearer, Some("discarded"));
        assert!(!format!("{args:?}").contains(canary));

        assert!(
            Cli::try_parse_from(["vyane", "a2a", "discover", "--url", "http://127.0.0.1:9/",])
                .is_err()
        );

        let send = Cli::try_parse_from([
            "vyane",
            "a2a",
            "http-send",
            "--http",
            "http://127.0.0.1:9/",
            "--bearer-env",
            "VYANE_A2A_TOKEN",
            "--id",
            "task-1",
            "--text",
            "hello",
            "--history-length",
            "2",
        ])
        .unwrap();
        let Command::A2a(A2aCommand::HttpSend(args)) = send.command else {
            panic!("expected a2a http-send");
        };
        assert_eq!(args.http, "http://127.0.0.1:9/");
        assert_eq!(args.auth.bearer_env, "VYANE_A2A_TOKEN");
        assert_eq!(args.id, "task-1");
        assert_eq!(args.text.as_deref(), Some("hello"));
        assert_eq!(args.history_length, Some(2));
        assert!(args.auth.raw_bearer.is_none());
        assert!(!args.auth.json);

        let get = Cli::try_parse_from([
            "vyane",
            "a2a",
            "http-get",
            "--http",
            "http://127.0.0.1:9/",
            "--bearer-env",
            "VYANE_A2A_TOKEN",
            "--id",
            "task-1",
        ])
        .unwrap();
        let Command::A2a(A2aCommand::HttpGet(args)) = get.command else {
            panic!("expected a2a http-get");
        };
        assert_eq!(args.auth.bearer_env, "VYANE_A2A_TOKEN");
        assert_eq!(args.id, "task-1");
        assert_eq!(args.history_length, None);

        let cancel = Cli::try_parse_from([
            "vyane",
            "a2a",
            "http-cancel",
            "--http",
            "http://127.0.0.1:9/",
            "--bearer-env",
            "VYANE_A2A_TOKEN",
            "--id",
            "task-1",
            "--json",
        ])
        .unwrap();
        let Command::A2a(A2aCommand::HttpCancel(args)) = cancel.command else {
            panic!("expected a2a http-cancel");
        };
        assert!(args.auth.json);
        assert_eq!(args.id, "task-1");

        let serve = Cli::try_parse_from([
            "vyane",
            "a2a",
            "serve",
            "--bind",
            "127.0.0.1:0",
            "--bearer-env",
            "VYANE_A2A_TOKEN",
        ])
        .unwrap();
        let Command::A2a(A2aCommand::Serve(args)) = serve.command else {
            panic!("expected a2a serve");
        };
        assert_eq!(args.bind, "127.0.0.1:0");
        assert_eq!(args.bearer_env, "VYANE_A2A_TOKEN");
        assert_eq!(args.name, "vyane");
        assert!(args.raw_bearer.is_none());

        let local = Cli::try_parse_from([
            "vyane",
            "a2a",
            "send",
            "--from",
            "sender",
            "recipient",
            "body",
        ])
        .unwrap();
        let Command::A2a(A2aCommand::Send(args)) = local.command else {
            panic!("expected local a2a send");
        };
        assert_eq!(args.from, "sender");
        assert_eq!(args.to, "recipient");
        assert_eq!(args.body, vec!["body".to_string()]);
        assert!(
            Cli::try_parse_from([
                "vyane",
                "a2a",
                "send",
                "--http",
                "http://127.0.0.1:9/",
                "--from",
                "sender",
                "recipient",
                "body",
            ])
            .is_err()
        );
    }
}
