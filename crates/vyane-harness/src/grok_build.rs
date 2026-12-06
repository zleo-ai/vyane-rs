//! [`Harness`] for the **Grok Build CLI**, one JSON round.
//!
//! Command shape for [`Sandbox::Write`] and [`Sandbox::Full`] before a Windows
//! launch relocates the prompt:
//!
//! ```text
//! grok --prompt-file /dev/stdin --output-format json
//!      [-m MODEL] [--reasoning-effort EFFORT]
//!      [--sandbox PROFILE] [--resume ID]
//!      [caller passthrough flags]
//! ```
//!
//! The prompt is never an argv token. On POSIX it is the child stdin payload,
//! read through `--prompt-file /dev/stdin`. When the working directory has
//! project instructions, a bounded `AGENTS.md` preamble is prepended to that
//! payload on every host. No qualifying file leaves the bytes unchanged. On
//! native Windows `/dev/stdin` does not exist, so `Write` and `Full` write a
//! private UTF-8 LF file in a fresh directory under the system temp
//! (`std::env::temp_dir`, prefix
//! `vyane-grok-prompt-`). `VYANE_RUN_TMP_BASE` is not consulted. Git must report
//! that this directory is outside every work tree before the file is written;
//! repository-location variables are removed from both the probe and the child,
//! and a declared `GIT_WORK_TREE` cannot contain the directory. The file and
//! its directory are removed when the child exits. Stdin is empty. `Write` and
//! `Full` on Windows also pass `--always-approve` once. A caller cannot turn
//! that flag off. POSIX does not add it.
//!
//! * [`Sandbox::ReadOnly`] is refused with [`ErrorKind::Unsupported`] before
//!   any process starts and before a prompt directory is created, on POSIX and
//!   on Windows. Vendor `--sandbox read-only` and `--permission-mode plan` do
//!   not stop writes. The read-only tier is a bubblewrap view; this adapter
//!   does not build that view, and the bare CLI is not started in its place.
//! * [`Sandbox::Write`] and [`Sandbox::Full`] do not add a vendor sandbox flag
//!   or `--permission-mode`. POSIX does not add `--always-approve`. Windows
//!   adds that one flag for these two tiers. An explicit `sandbox_profile`
//!   string in [`vyane_core::GenParams::extra`] is still passed through as
//!   `--sandbox`, which is not a mapping of Vyane's sandbox tiers and is not
//!   an enforcement claim. Workspace scoping for these tiers is the child
//!   working directory. On Windows that directory is canonicalized when it
//!   exists, `PWD` is set to the same path, and Git repository-location
//!   variables are removed from the child environment. POSIX leaves those
//!   variables in place and does not synthesize `PWD`.
//! * `--resume <id>` continues a native session from `job.resume`. The child
//!   working directory is the job workdir. This adapter does not add a
//!   separate resume-directory flag.
//! * `-m` receives the job model id when it is non-empty. A `model` string in
//!   `params.extra` is used only when the job model id is empty.
//! * `--reasoning-effort` comes from `params.extra["reasoning_effort"]` when
//!   that key is present, and otherwise from [`vyane_core::GenParams::effort`].
//!   A present null, false, or empty string omits the flag. Temperature and
//!   other generation fields are not rewritten into flags.
//! * Remaining `params.extra` entries follow the passthrough rules: snake case
//!   becomes a kebab flag, true emits the flag alone, false and null are
//!   skipped, strings that start with `-` are dropped before they become
//!   values, and an object value is refused before spawn. Identity keys
//!   (`owner_user_id`, `bound_owner`, `run_id`, and their kebab aliases) are
//!   never flags. Private view keys are removed and are not a read-only view.
//! * A non-empty endpoint base URL, or any endpoint credential, is refused
//!   before spawn. This adapter injects no credential. `XAI_API_KEY` is
//!   removed from the child environment after the policy is applied, including
//!   a different ASCII case and a caller injection. Subscription login and
//!   metered API billing stay separate.
//! * `--output-format` defaults to `json`. One pretty-printed JSON object is
//!   recovered from stdout and then stderr, including when log lines surround
//!   it. A line is a candidate only when, after leading whitespace, it starts
//!   with `{`. `text` is the answer. A non-empty `sessionId` is kept.
//!   `stopReason` of `cancelled` is a failure even when the process exits 0.
//!   A truthy `error` field is a failure. Output with no JSON object is a
//!   failure, not an answer. An empty `text` is a failure. `usage.input_tokens`
//!   and `usage.output_tokens` stay the raw fields. `reasoning_tokens` and
//!   `cache_read_input_tokens` are stored beside them and are not added into
//!   the input count. A negative count is stored as zero. `cache_creation_input_tokens`, `total_tokens`,
//!   `total_cost_usd`, and `modelUsage` are not fields of
//!   [`vyane_core::HarnessOutcome`]. `total_tokens` is used only as the Python
//!   gate for whether a usage object exists; when the vendor reports only that
//!   total, the split counts stay zero.
//!
//! [`Harness::run_stream`] uses the same launch with `--output-format
//! stream-json` forced, on both hosts, and maps each stdout line through
//! `agent_stream`: thinking deltas, assistant text, tool starts and tool
//! results. The answer, `session_id` and `usage` come from the last `result`
//! line; `is_error`, a `subtype` other than `success`, or an empty `result` is
//! a failure. Grok Build prints no permission-request event in this mode.
//!
//! A pinned workdir and live spawn authority fail closed before a process
//! starts, for both run and stream. A lifecycle reporter is also refused
//! before spawn.
//!
//! This type is not selected by the service assembler. Profiles and routing
//! keep the Claude Code and Codex CLI support matrix. Callers construct it.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio_util::sync::CancellationToken;
use vyane_core::error::{ErrorKind, Result, VyaneError};
use vyane_core::run::Usage;
use vyane_core::target::{Endpoint, HarnessKind, Sandbox};
use vyane_core::task::Effort;
use vyane_core::traits::{Harness, HarnessJob, HarnessOutcome, HarnessStreamEvent};

use crate::spawn::{
    RunControl, RunResult, Termination, env_key_list, parent_env_snapshot, run_capture_with_stdin,
    run_stream_capture_with_pinned, run_stream_capture_with_stdin,
};

/// Receives each stdout line while a streaming run is in progress.
type LineSink = Box<dyn FnMut(&str) + Send + Sync>;

/// Metered API key. This adapter removes it and never injects it.
const ENV_API_KEY: &str = "XAI_API_KEY";

/// Windows `Write` / `Full` cannot launch unless headless approval stays on.
const WINDOWS_ALWAYS_APPROVE_REQUIRED: &str =
    "Windows grok-build write/full requires --always-approve; always_approve=False is refused";

/// Git repository-location variables removed from a Windows child and its probe.
const WINDOWS_GIT_ENV_REMOVALS: &[&str] = &[
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_COMMON_DIR",
    "GIT_CEILING_DIRECTORIES",
    "GIT_DISCOVERY_ACROSS_FILESYSTEM",
    "GIT_IMPLICIT_WORK_TREE",
];

const PROMPT_DIR_PREFIX: &str = "vyane-grok-prompt-";
const WINDOWS_PROMPT_NAME: &str = "vyane-grok-prompt.txt";
const NOT_A_REPOSITORY: &str =
    "fatal: not a git repository (or any of the parent directories): .git";
const OUTSIDE_DECLARED_WORKTREE: &str =
    "grok prompt file must stay outside environment-declared git worktrees";
const OUTSIDE_EVERY_WORKTREE: &str = "grok prompt file must stay outside every git worktree";
const GIT_NOT_FOUND: &str = "Cannot verify grok prompt location: git not found on child PATH";
const GIT_PROBE_TIMEOUT: &str = "Cannot verify grok prompt location: git probe timed out";
const GIT_PROBE_UNAVAILABLE: &str = "Cannot verify grok prompt location: git probe unavailable";
const GIT_PROBE_INVALID: &str = "Cannot verify grok prompt worktree location: invalid git response";
const MISSING_PROMPT_PAIR: &str =
    "grok-build on Windows did not find --prompt-file /dev/stdin to replace";
const GIT_PROBE_TIMEOUT_SECS: u64 = 15;

/// Documented Grok Build binary name, resolved through `PATH` at spawn time.
const BIN: &str = "grok";

/// Stable [`HarnessKind::Other`] token for this adapter.
const KIND: &str = "grok-build";

/// POSIX prompt path. Windows launches replace this with a private temp file.
const POSIX_PROMPT_FILE: &str = "/dev/stdin";

const NO_RESULT_DOCUMENT: &str = "grok-build output has no JSON result document";
const GROK_RUN_CANCELLED: &str = "grok-build run was cancelled (stopReason=cancelled)";
const GROK_READONLY_AUTH_REFRESH_FAILURE: &str = "\
grok auth refresh failed: the access token has to be refreshed outside \
the read-only view (grok could not take its auth lock on a read-only \
filesystem and ran without credentials, so its model catalog was empty; \
the 'unknown model id' that follows is a consequence, not the cause). \
Run `grok models` outside the view, or `grok login` if that fails";

const VIEW_DBUS_SOCKET_KEY: &str = "_readonly_view_dbus_socket";
const VIEW_HIDE_PATHS_KEY: &str = "_readonly_view_hide_paths";

const IDENTITY_SKIP: &[&str] = &[
    "owner_user_id",
    "bound_owner",
    "run_id",
    "owner-user-id",
    "bound-owner",
    "run-id",
];

/// Substring checks start at this length so a short prompt is not treated as
/// part of an unrelated flag.
const EMBEDDED_PROMPT_MIN_CHARS: usize = 40;

/// Host prompt transport this adapter can state honestly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PromptHost {
    Posix,
    Windows,
}

fn current_prompt_host() -> PromptHost {
    if cfg!(windows) {
        PromptHost::Windows
    } else {
        PromptHost::Posix
    }
}

/// `Harness` adapter for one Grok Build JSON round.
///
/// POSIX `Write` and `Full` pipe the prompt to `--prompt-file /dev/stdin`.
/// Native Windows `Write` and `Full` pass a private prompt file,
/// `--always-approve`, a scrubbed Git location environment, and `PWD`.
/// [`Sandbox::ReadOnly`] is refused on every host. Callers construct this
/// adapter; the service assembler does not select it.
#[derive(Debug, Clone)]
pub struct GrokBuildHarness {
    bin: String,
    parent_env: Option<Vec<(String, String)>>,
    prompt_temp_base: Option<PathBuf>,
}

impl GrokBuildHarness {
    pub fn new() -> Self {
        Self {
            bin: BIN.into(),
            parent_env: None,
            prompt_temp_base: None,
        }
    }

    /// Construct a harness with an explicit binary path or name.
    ///
    /// Tests use this with a fake executable. Production callers normally use
    /// [`Self::new`] and resolve `grok` through `PATH`.
    pub fn with_binary(bin: impl Into<String>) -> Self {
        Self {
            bin: bin.into(),
            parent_env: None,
            prompt_temp_base: None,
        }
    }

    #[doc(hidden)]
    pub fn with_binary_and_parent_env_for_tests(
        bin: impl Into<String>,
        parent_env: Vec<(String, String)>,
    ) -> Self {
        Self {
            bin: bin.into(),
            parent_env: Some(parent_env),
            prompt_temp_base: None,
        }
    }

    /// Parent directory for the Windows prompt file. Production leaves this
    /// unset and uses the system temp, ignoring `VYANE_RUN_TMP_BASE`.
    #[doc(hidden)]
    #[must_use]
    pub fn with_prompt_temp_base_for_tests(mut self, base: impl Into<PathBuf>) -> Self {
        self.prompt_temp_base = Some(base.into());
        self
    }

    fn prepare_child(&self, job: &HarnessJob, host: PromptHost) -> Result<PreparedChild> {
        let parent = self.parent_env.clone().unwrap_or_else(parent_env_snapshot);
        let declared_values = collect_git_work_tree_values(&parent, job);
        let mut env = job
            .env
            .build_for_platform(parent, host == PromptHost::Windows);
        remove_env_ignore_ascii_case(&mut env, &[ENV_API_KEY]);
        let workdir = nonempty_workdir(job).map(Path::to_path_buf);
        if host != PromptHost::Windows {
            return Ok(PreparedChild {
                env,
                cwd: workdir,
                declared_worktrees: Vec::new(),
            });
        }
        remove_env_ignore_ascii_case(&mut env, WINDOWS_GIT_ENV_REMOVALS);
        let resolved_workdir =
            match workdir.as_deref() {
                Some(dir) => Some(resolve_path(dir).map_err(|err| {
                    io_error(format!("grok-build could not resolve workdir: {err}"))
                })?),
                None => None,
            };
        let declared_worktrees = if declared_values.is_empty() {
            Vec::new()
        } else {
            let base = match &resolved_workdir {
                Some(dir) => dir.clone(),
                None => std::env::current_dir().map_err(|err| {
                    io_error(format!(
                        "grok-build could not resolve the current directory: {err}"
                    ))
                })?,
            };
            resolve_declared_worktrees(&base, &declared_values)?
        };
        let cwd = if let Some(resolved) = resolved_workdir {
            remove_env_ignore_ascii_case(&mut env, &["PWD"]);
            env.insert("PWD".to_string(), path_display(&resolved));
            Some(resolved)
        } else {
            None
        };
        Ok(PreparedChild {
            env,
            cwd,
            declared_worktrees,
        })
    }

    fn classify_result(&self, result: RunResult, stream: bool) -> Result<HarnessOutcome> {
        match result.termination {
            Termination::Cancelled => Err(VyaneError::cancelled()),
            Termination::TimedOut => Err(VyaneError::new(
                ErrorKind::Timeout,
                "grok-build harness timed out",
            )),
            Termination::Exited(code) if stream => {
                classify_stream_exit(code, &result.stdout, &result.stderr, result.duration)
            }
            Termination::Exited(code) => {
                classify_exit(code, &result.stdout, &result.stderr, result.duration)
            }
        }
    }
}

impl Default for GrokBuildHarness {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
struct Launch {
    args: Vec<String>,
    cwd: Option<PathBuf>,
}

fn unsupported(message: impl Into<String>) -> VyaneError {
    VyaneError::new(ErrorKind::Unsupported, message)
}

fn build_launch(job: &HarnessJob, host: PromptHost) -> Result<Launch> {
    if job.sandbox == Sandbox::ReadOnly {
        return Err(unsupported(
            "grok-build refuses to spawn for sandbox read-only: vendor --sandbox and --permission-mode flags are not enforcement, and this adapter does not build the bubblewrap read-only view, so the bare CLI is not started",
        ));
    }
    reject_endpoint(job.endpoint.as_ref())?;
    if job.harness_lifecycle_reporter.is_some() {
        return Err(unsupported(
            "grok-build refuses to spawn because the prompt is delivered on stdin and cannot share that pipe with a lifecycle start gate",
        ));
    }
    if host == PromptHost::Windows {
        enforce_windows_always_approve(&job.params.extra)?;
    }

    let args = build_argv(job, host)?;
    assert_prompt_not_in_argv(&args, &job.prompt)?;
    Ok(Launch {
        args,
        cwd: nonempty_workdir(job).map(Path::to_path_buf),
    })
}

fn reject_endpoint(endpoint: Option<&Endpoint>) -> Result<()> {
    let Some(endpoint) = endpoint else {
        return Ok(());
    };
    if !endpoint.base_url.is_empty() || endpoint.auth.is_some() {
        return Err(unsupported(
            "grok-build refuses to spawn because this adapter injects no endpoint and never sets XAI_API_KEY",
        ));
    }
    Ok(())
}

fn build_argv(job: &HarnessJob, host: PromptHost) -> Result<Vec<String>> {
    let mut extra = sanitize_extra(&job.params.extra);
    extra.remove(VIEW_DBUS_SOCKET_KEY);
    extra.remove(VIEW_HIDE_PATHS_KEY);
    extra.remove("provider");
    if host == PromptHost::Windows {
        extra.remove("always-approve");
        extra.remove("always_approve");
        extra.insert("always_approve".to_string(), Value::Bool(true));
    }

    let output_format = consume_output_format(&mut extra)?;
    let model = consume_model(&mut extra, job.model.as_str())?;
    let reasoning = consume_reasoning(&mut extra, job.params.effort)?;
    let sandbox_profile = consume_sandbox_profile(&mut extra)?;
    let passthrough = extra_flags(&extra)?;

    let mut args = vec!["--prompt-file".to_string(), POSIX_PROMPT_FILE.to_string()];
    if !output_format.is_empty() {
        args.push("--output-format".into());
        args.push(output_format);
    }
    if !model.is_empty() {
        args.push("-m".into());
        args.push(model);
    }
    if let Some(effort) = reasoning {
        args.push("--reasoning-effort".into());
        args.push(effort);
    }
    if let Some(profile) = sandbox_profile {
        args.push("--sandbox".into());
        args.push(profile);
    }
    if let Some(id) = job.resume.as_ref().filter(|id| !id.is_empty()) {
        args.push("--resume".into());
        args.push(id.clone());
    }
    args.extend(passthrough);
    Ok(args)
}

fn consume_output_format(extra: &mut Map<String, Value>) -> Result<String> {
    match extra.remove("output_format") {
        None => Ok("json".to_string()),
        Some(Value::String(value)) => Ok(value),
        Some(_) => Err(unsupported(
            "grok-build refuses to spawn because output_format must be a string",
        )),
    }
}

fn consume_model(extra: &mut Map<String, Value>, job_model: &str) -> Result<String> {
    let from_extra = match extra.remove("model") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) => Some(value),
        Some(_) => {
            return Err(unsupported(
                "grok-build refuses to spawn because model extra must be a string",
            ));
        }
    };
    if !job_model.is_empty() {
        return Ok(job_model.to_string());
    }
    Ok(from_extra.unwrap_or_default())
}

fn consume_reasoning(
    extra: &mut Map<String, Value>,
    effort: Option<Effort>,
) -> Result<Option<String>> {
    match extra.remove("reasoning_effort") {
        None => Ok(effort.map(|effort| effort.as_str().to_string())),
        Some(Value::Null) | Some(Value::Bool(false)) => Ok(None),
        Some(Value::String(value)) if value.is_empty() => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(unsupported(
            "grok-build refuses to spawn because reasoning_effort must be a string",
        )),
    }
}

fn consume_sandbox_profile(extra: &mut Map<String, Value>) -> Result<Option<String>> {
    match extra.remove("sandbox_profile") {
        None | Some(Value::Null) | Some(Value::Bool(false)) => Ok(None),
        Some(Value::String(value)) if value.is_empty() => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(unsupported(
            "grok-build refuses to spawn because sandbox_profile must be a string",
        )),
    }
}

fn sanitize_extra(extra: &Map<String, Value>) -> Map<String, Value> {
    let mut safe = Map::new();
    for (key, value) in extra {
        match value {
            Value::String(text) if text.starts_with('-') => {}
            Value::Array(items) => {
                let filtered = items
                    .iter()
                    .filter(|item| match item {
                        Value::String(text) => !text.starts_with('-'),
                        _ => true,
                    })
                    .cloned()
                    .collect();
                safe.insert(key.clone(), Value::Array(filtered));
            }
            other => {
                safe.insert(key.clone(), other.clone());
            }
        }
    }
    safe
}

fn extra_flags(extra: &Map<String, Value>) -> Result<Vec<String>> {
    let mut tokens = Vec::new();
    for (key, value) in extra {
        if IDENTITY_SKIP.contains(&key.as_str()) {
            continue;
        }
        let flag = flag_name(key);
        match value {
            Value::Null | Value::Bool(false) => {}
            Value::Bool(true) => tokens.push(flag),
            Value::Array(items) => {
                for item in items {
                    if item.is_null() {
                        continue;
                    }
                    tokens.push(flag.clone());
                    tokens.push(scalar_flag(key, item)?);
                }
            }
            other => {
                tokens.push(flag);
                tokens.push(scalar_flag(key, other)?);
            }
        }
    }
    Ok(tokens)
}

fn flag_name(key: &str) -> String {
    format!("--{}", key.replace('_', "-"))
}

fn scalar_flag(key: &str, value: &Value) -> Result<String> {
    match value {
        Value::Bool(true) => Ok("True".to_string()),
        Value::Bool(false) => Ok("False".to_string()),
        Value::Number(number) => Ok(number_flag(number)),
        Value::String(text) => Ok(text.clone()),
        Value::Null | Value::Array(_) | Value::Object(_) => Err(unsupported(format!(
            "grok-build refuses to spawn because extra argument `{key}` is not a scalar flag value"
        ))),
    }
}

fn number_flag(number: &serde_json::Number) -> String {
    if let Some(value) = number.as_i64() {
        return value.to_string();
    }
    if let Some(value) = number.as_u64() {
        return value.to_string();
    }
    if let Some(value) = number.as_f64()
        && value.is_finite()
    {
        let rendered = format!("{value}");
        if rendered.contains('.') || rendered.contains('e') || rendered.contains('E') {
            return rendered;
        }
        return format!("{rendered}.0");
    }
    number.to_string()
}

fn assert_prompt_not_in_argv(argv: &[String], prompt: &str) -> Result<()> {
    if prompt.is_empty() {
        return Ok(());
    }
    let check_substring = prompt.chars().count() >= EMBEDDED_PROMPT_MIN_CHARS;
    for (index, token) in argv.iter().enumerate() {
        let leaked = token == prompt || (check_substring && token.contains(prompt));
        if leaked {
            return Err(unsupported(format!(
                "grok-build refuses to spawn because the prompt is delivered on stdin and also appears in argv token {index}"
            )));
        }
    }
    Ok(())
}

fn classify_exit(
    code: i32,
    stdout: &str,
    stderr: &str,
    duration: std::time::Duration,
) -> Result<HarnessOutcome> {
    let parsed = parse_grok_output(stdout, stderr);
    if code != 0 {
        return Err(VyaneError::new(
            ErrorKind::HarnessFailed,
            nonzero_message(code, &parsed.error_text, stdout, stderr),
        ));
    }
    if parsed.error_text.is_empty() && !parsed.text.is_empty() {
        return Ok(HarnessOutcome {
            text: parsed.text,
            native_session_id: parsed.session_id,
            usage: parsed.usage,
            exit_code: code,
            duration,
        });
    }
    Err(VyaneError::new(
        ErrorKind::HarnessFailed,
        failure_message(&parsed.error_text, &parsed.raw),
    ))
}

/// Classify a `stream-json` run from its last `result` line.
fn classify_stream_exit(
    code: i32,
    stdout: &str,
    stderr: &str,
    duration: std::time::Duration,
) -> Result<HarnessOutcome> {
    if code != 0 {
        // Stream stdout holds tool_call lines whose results can include file
        // contents. Only the final result line may reach the error message.
        let result_only = crate::agent_stream::last_result_line(stdout).unwrap_or_default();
        return classify_exit(code, result_only, stderr, duration);
    }
    let Some(line) = crate::agent_stream::last_result_line(stdout) else {
        return Err(VyaneError::new(
            ErrorKind::HarnessFailed,
            "grok-build stream ended without a result line",
        ));
    };
    let value: Value = serde_json::from_str(line).map_err(|_| {
        VyaneError::new(
            ErrorKind::HarnessFailed,
            "grok-build stream result line was not JSON",
        )
    })?;
    let text = value
        .get("result")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let is_error = value
        .get("is_error")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let subtype = value.get("subtype").and_then(Value::as_str);
    if is_error || subtype.is_some_and(|subtype| subtype != "success") || text.is_empty() {
        let detail = match subtype {
            Some(subtype) => format!(" ({subtype})"),
            None => String::new(),
        };
        return Err(VyaneError::new(
            ErrorKind::HarnessFailed,
            format!(
                "grok-build stream returned an error result{detail}: {}",
                bound_text(text)
            ),
        ));
    }
    Ok(HarnessOutcome {
        text: text.to_string(),
        native_session_id: value
            .get("session_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_string),
        usage: crate::agent_stream::result_usage(line),
        exit_code: code,
        duration,
    })
}

/// Force `--output-format stream-json` in a launch built for one JSON round.
fn force_stream_format(args: &mut Vec<String>) {
    match args.iter().position(|arg| arg == "--output-format") {
        Some(index) if index + 1 < args.len() => args[index + 1] = "stream-json".into(),
        _ => {
            args.push("--output-format".into());
            args.push("stream-json".into());
        }
    }
}

fn failure_message(error_text: &str, raw: &str) -> String {
    let tail = bound_text(&raw.trim().replace('\n', " "));
    if error_text.is_empty() {
        if tail.is_empty() {
            return "grok-build JSON result did not include answer text".to_string();
        }
        return format!("grok-build JSON result did not include answer text; output tail: {tail}");
    }
    let detail = error_detail(error_text);
    if tail.is_empty() || tail.contains(error_text) || detail.contains(&tail) {
        format!("grok-build returned an error: {detail}")
    } else {
        format!("grok-build returned an error: {detail}; output tail: {tail}")
    }
}

fn nonzero_message(code: i32, error_text: &str, stdout: &str, stderr: &str) -> String {
    let tail = output_tail(stdout, stderr);
    let details = if error_text.is_empty() {
        if tail.is_empty() {
            format!("Command exited with code {code}")
        } else {
            tail
        }
    } else if tail.is_empty() || tail.contains(error_text) {
        error_detail(error_text)
    } else {
        format!("{}; output tail: {}", error_detail(error_text), tail)
    };
    format!("grok-build exited with code {code}: {details}")
}

fn error_detail(error_text: &str) -> String {
    if error_text == NO_RESULT_DOCUMENT
        || error_text == GROK_RUN_CANCELLED
        || error_text == GROK_READONLY_AUTH_REFRESH_FAILURE
        || error_text.chars().count() <= 200
    {
        error_text.to_string()
    } else {
        bound_text(error_text)
    }
}

fn output_tail(stdout: &str, stderr: &str) -> String {
    let mut combined = String::new();
    push_flat(&mut combined, stdout);
    push_flat(&mut combined, stderr);
    bound_text(combined.trim())
}

fn push_flat(combined: &mut String, text: &str) {
    let flat = text.trim().replace('\n', " ");
    if flat.is_empty() {
        return;
    }
    if !combined.is_empty() {
        combined.push(' ');
    }
    combined.push_str(&flat);
}

struct Parsed {
    text: String,
    session_id: Option<String>,
    error_text: String,
    usage: Option<Usage>,
    raw: String,
}

fn parse_grok_output(stdout: &str, stderr: &str) -> Parsed {
    let mut lines = Vec::new();
    lines.extend(stdout.lines().map(str::to_string));
    lines.extend(stderr.lines().map(str::to_string));
    let raw = lines.join("\n");
    let document = parse_result_document(&lines);
    let mut parsed = match document {
        None => Parsed {
            text: raw.clone(),
            session_id: None,
            error_text: NO_RESULT_DOCUMENT.to_string(),
            usage: None,
            raw,
        },
        Some(data) => {
            let text = match data.get("text") {
                Some(Value::String(text)) => text.clone(),
                _ => String::new(),
            };
            let session_id = match data.get("sessionId") {
                Some(Value::String(id)) if !id.is_empty() => Some(id.clone()),
                _ => None,
            };
            Parsed {
                text,
                session_id,
                error_text: error_from_document(&data),
                usage: parse_usage(&data),
                raw,
            }
        }
    };
    if (!parsed.error_text.is_empty() || parsed.text.is_empty()) && auth_refresh_failure(&lines) {
        parsed.error_text = GROK_READONLY_AUTH_REFRESH_FAILURE.to_string();
    }
    parsed
}

fn parse_result_document(lines: &[String]) -> Option<Map<String, Value>> {
    let joined = lines.join("\n");
    let mut offset = 0usize;
    for line in lines {
        let body = line.trim_start();
        if body.starts_with('{') {
            let start = offset + (line.len() - body.len());
            if let Some(object) = raw_decode_object(&joined[start..]) {
                return Some(object);
            }
        }
        offset = offset.saturating_add(line.len()).saturating_add(1);
    }
    None
}

fn raw_decode_object(input: &str) -> Option<Map<String, Value>> {
    let mut deserializer = serde_json::Deserializer::from_str(input);
    let value = Value::deserialize(&mut deserializer).ok()?;
    value.as_object().cloned()
}

fn error_from_document(data: &Map<String, Value>) -> String {
    let mut error_text = match data.get("error").filter(|value| json_truthy(value)) {
        Some(Value::String(text)) => text.clone(),
        Some(other) => {
            serde_json::to_string(other).unwrap_or_else(|_| "unprintable error".to_string())
        }
        None => String::new(),
    };
    if data.get("stopReason").and_then(Value::as_str) == Some("cancelled") {
        if error_text.is_empty() {
            error_text = GROK_RUN_CANCELLED.to_string();
        } else {
            error_text = format!("{error_text}; {GROK_RUN_CANCELLED}");
        }
    }
    error_text
}

fn json_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => !number_is_zero(number),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

fn number_is_zero(number: &serde_json::Number) -> bool {
    number.as_f64().is_some_and(|value| value == 0.0)
        || number.as_i64() == Some(0)
        || number.as_u64() == Some(0)
}

fn parse_usage(data: &Map<String, Value>) -> Option<Usage> {
    let usage = data.get("usage")?.as_object()?;
    let input_tokens = int_value(usage.get("input_tokens"));
    let output_tokens = int_value(usage.get("output_tokens"));
    let mut total_tokens = int_value(usage.get("total_tokens"));
    if total_tokens == 0 {
        total_tokens = input_tokens.saturating_add(output_tokens);
    }
    if input_tokens == 0 && output_tokens == 0 && total_tokens == 0 {
        return None;
    }
    Some(Usage {
        input_tokens,
        output_tokens,
        reasoning_tokens: reported_count(usage, "reasoning_tokens"),
        cached_input_tokens: reported_count(usage, "cache_read_input_tokens"),
    })
}

fn reported_count(usage: &Map<String, Value>, key: &str) -> Option<u64> {
    usage.get(key).map(|value| int_value(Some(value)))
}

fn int_value(value: Option<&Value>) -> u64 {
    let Some(value) = value else {
        return 0;
    };
    match value {
        Value::Bool(true) => 1,
        Value::Bool(false) | Value::Null | Value::Array(_) | Value::Object(_) => 0,
        Value::Number(number) => number_to_count(number),
        Value::String(text) => parse_int_string(text),
    }
}

fn number_to_count(number: &serde_json::Number) -> u64 {
    if let Some(value) = number.as_u64() {
        return value;
    }
    if let Some(value) = number.as_i64() {
        return if value < 0 {
            0
        } else {
            u64::try_from(value).unwrap_or(0)
        };
    }
    if let Some(value) = number.as_f64()
        && value.is_finite()
        && value > 0.0
        && value < u64::MAX as f64
    {
        return value.trunc() as u64;
    }
    0
}

fn parse_int_string(text: &str) -> u64 {
    let text = text.trim();
    let digits = text.strip_prefix('+').unwrap_or(text);
    if digits.is_empty()
        || digits.starts_with('-')
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
    {
        return 0;
    }
    digits.parse::<u64>().unwrap_or(0)
}

fn auth_refresh_failure(lines: &[String]) -> bool {
    let mut lock_on_readonly_fs = false;
    let mut no_credentials = false;
    for raw in lines {
        let line = strip_ansi(raw);
        if line.contains("auth lock")
            && (line.contains("Read-only file system") || line.contains("os error 30"))
        {
            lock_on_readonly_fs = true;
        }
        if line.contains("No auth credentials") {
            no_credentials = true;
        }
    }
    lock_on_readonly_fs && no_credentials
}

fn strip_ansi(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find('\u{1b}') {
        out.push_str(&rest[..start]);
        let after = &rest[start..];
        if let Some(stripped) = consume_ansi(after) {
            rest = stripped;
        } else {
            out.push('\u{1b}');
            rest = &after['\u{1b}'.len_utf8()..];
        }
    }
    out.push_str(rest);
    out
}

fn consume_ansi(text: &str) -> Option<&str> {
    let bytes = text.as_bytes();
    if bytes.len() < 3 || bytes[0] != 0x1b || bytes[1] != b'[' {
        return None;
    }
    let mut index = 2;
    while index < bytes.len() && (bytes[index].is_ascii_digit() || bytes[index] == b';') {
        index += 1;
    }
    if index < bytes.len() && bytes[index].is_ascii_alphabetic() {
        Some(&text[index + 1..])
    } else {
        None
    }
}

struct PreparedChild {
    env: BTreeMap<String, String>,
    cwd: Option<PathBuf>,
    declared_worktrees: Vec<PathBuf>,
}

/// Deletes the Windows prompt file and its directory on drop.
struct PromptFileGuard {
    dir: Option<PathBuf>,
    file: Option<PathBuf>,
}

impl PromptFileGuard {
    fn new(dir: PathBuf) -> Self {
        Self {
            dir: Some(dir),
            file: None,
        }
    }

    fn dir(&self) -> Option<&Path> {
        self.dir.as_deref()
    }

    fn set_file(&mut self, file: PathBuf) {
        self.file = Some(file);
    }

    /// Remove the prompt file and directory, then disarm [`Drop`].
    fn cleanup(mut self) -> std::io::Result<()> {
        self.cleanup_paths()
    }

    fn cleanup_paths(&mut self) -> std::io::Result<()> {
        let file_error = self.remove_file().err();
        let dir_error = self.remove_dir().err();
        if self.dir.is_none() {
            self.file = None;
        }
        if self.file.is_none() && self.dir.is_none() {
            return Ok(());
        }
        Err(file_error
            .or(dir_error)
            .unwrap_or_else(|| std::io::Error::other("grok prompt cleanup failed")))
    }

    fn remove_file(&mut self) -> std::io::Result<()> {
        let Some(path) = self.file.take() else {
            return Ok(());
        };
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => {
                self.file = Some(path);
                Err(err)
            }
        }
    }

    fn remove_dir(&mut self) -> std::io::Result<()> {
        let Some(path) = self.dir.take() else {
            return Ok(());
        };
        match std::fs::remove_dir(&path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(_) => match std::fs::remove_dir_all(&path) {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(err) => {
                    self.dir = Some(path);
                    Err(err)
                }
            },
        }
    }
}

impl Drop for PromptFileGuard {
    fn drop(&mut self) {
        let _ = self.cleanup_paths();
    }
}

fn io_error(message: impl Into<String>) -> VyaneError {
    VyaneError::new(ErrorKind::Io, message)
}

fn secure_io(err: vyane_core::SecureFileError) -> VyaneError {
    io_error(err.to_string())
}

fn release_guard(guard: PromptFileGuard, err: VyaneError) -> VyaneError {
    match guard.cleanup() {
        Ok(()) => err,
        Err(cleanup) => io_error(format!("{err}; prompt cleanup failed: {cleanup}")),
    }
}

fn nonempty_workdir(job: &HarnessJob) -> Option<&Path> {
    job.workdir
        .as_deref()
        .filter(|dir| !dir.as_os_str().is_empty())
}

fn enforce_windows_always_approve(extra: &serde_json::Map<String, Value>) -> Result<()> {
    for key in ["always_approve", "always-approve"] {
        if let Some(value) = extra.get(key)
            && !matches!(value, Value::Bool(true))
        {
            return Err(unsupported(WINDOWS_ALWAYS_APPROVE_REQUIRED));
        }
    }
    Ok(())
}

fn remove_env_ignore_ascii_case(env: &mut BTreeMap<String, String>, names: &[&str]) {
    let doomed: Vec<String> = env
        .keys()
        .filter(|key| names.iter().any(|name| key.eq_ignore_ascii_case(name)))
        .cloned()
        .collect();
    for key in doomed {
        env.remove(&key);
    }
}

fn collect_git_work_tree_values(parent: &[(String, String)], job: &HarnessJob) -> Vec<String> {
    let mut values = Vec::new();
    for (key, value) in parent {
        if key.eq_ignore_ascii_case("GIT_WORK_TREE") && !value.is_empty() {
            values.push(value.clone());
        }
    }
    for (key, secret) in &job.env.inject {
        if key.eq_ignore_ascii_case("GIT_WORK_TREE") {
            let value = secret.expose();
            if !value.is_empty() {
                values.push(value.to_string());
            }
        }
    }
    values
}

fn resolve_declared_worktrees(base: &Path, values: &[String]) -> Result<Vec<PathBuf>> {
    let mut roots = Vec::with_capacity(values.len());
    for value in values {
        let resolved = resolve_path(&base.join(value))
            .map_err(|err| io_error(format!("{OUTSIDE_DECLARED_WORKTREE}: {err}")))?;
        roots.push(resolved);
    }
    Ok(roots)
}

fn resolve_path(path: &Path) -> std::io::Result<PathBuf> {
    let resolved = match std::fs::canonicalize(path) {
        Ok(path) => path,
        Err(_) => std::path::absolute(path)?,
    };
    Ok(PathBuf::from(
        vyane_core::pathsformats::strip_extended_path_prefix(&resolved.to_string_lossy()),
    ))
}

fn path_display(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn declared_worktree_contains(root: &Path, candidate: &Path) -> bool {
    declared_worktree_contains_with(root, candidate, cfg!(windows))
}

fn declared_worktree_contains_with(root: &Path, candidate: &Path, case_insensitive: bool) -> bool {
    let root_parts: Vec<&OsStr> = root
        .components()
        .map(|component| component.as_os_str())
        .collect();
    let candidate_parts: Vec<&OsStr> = candidate
        .components()
        .map(|component| component.as_os_str())
        .collect();
    if root_parts.is_empty() || candidate_parts.len() < root_parts.len() {
        return false;
    }
    root_parts
        .iter()
        .zip(candidate_parts.iter())
        .all(|(root_part, candidate_part)| {
            components_equal(root_part, candidate_part, case_insensitive)
        })
}

fn components_equal(left: &OsStr, right: &OsStr, case_insensitive: bool) -> bool {
    if left == right {
        return true;
    }
    if !case_insensitive {
        return false;
    }
    match (left.to_str(), right.to_str()) {
        (Some(left), Some(right)) => left.eq_ignore_ascii_case(right),
        _ => false,
    }
}

pub(crate) fn delivered_prompt(job: &HarnessJob) -> String {
    crate::agents_md::compose_prompt_with_agents_md(&job.prompt, job.workdir.as_deref())
}

fn prompt_file_bytes(prompt: &str) -> Vec<u8> {
    prompt
        .replace("\r\n", "\n")
        .replace('\r', "\n")
        .into_bytes()
}

fn write_prompt_file(directory: &Path, prompt: &str) -> Result<PathBuf> {
    let path = directory.join(WINDOWS_PROMPT_NAME);
    let mut file = match vyane_core::securefile::open_nofollow(
        &path,
        vyane_core::OpenFlags::WRONLY | vyane_core::OpenFlags::CREAT | vyane_core::OpenFlags::EXCL,
        vyane_core::PRIVATE_FILE_MODE,
    ) {
        Ok(file) => file,
        Err(err) => return Err(secure_io(err)),
    };
    if let Err(err) = std::io::Write::write_all(&mut file, &prompt_file_bytes(prompt)) {
        drop(file);
        let _ = std::fs::remove_file(&path);
        return Err(io_error(format!("grok prompt file write failed: {err}")));
    }
    if let Err(err) = vyane_core::securefile::make_private_fd(&file, vyane_core::PRIVATE_FILE_MODE)
    {
        drop(file);
        let _ = std::fs::remove_file(&path);
        return Err(secure_io(err));
    }
    drop(file);
    Ok(path)
}

fn replace_posix_prompt_file(args: &[String], path: &str) -> Result<Vec<String>> {
    let mut rewritten = Vec::with_capacity(args.len());
    let mut replaced = false;
    let mut index = 0;
    while index < args.len() {
        if !replaced
            && args[index] == "--prompt-file"
            && index + 1 < args.len()
            && args[index + 1] == POSIX_PROMPT_FILE
        {
            rewritten.push("--prompt-file".to_string());
            rewritten.push(path.to_string());
            replaced = true;
            index += 2;
            continue;
        }
        rewritten.push(args[index].clone());
        index += 1;
    }
    if !replaced {
        return Err(io_error(MISSING_PROMPT_PAIR));
    }
    Ok(rewritten)
}

/// Whether git sees `directory` inside a work tree.
///
/// `Ok(false)` is the only outside answer. `Ok(true)` and every `Err` refuse
/// the prompt file.
fn classify_git_worktree_probe(exit_code: Option<i32>, stdout: &str, stderr: &str) -> Result<bool> {
    match (exit_code, stdout.trim(), stderr.trim()) {
        (Some(0), "false", "") => Ok(false),
        (Some(0), "true", "") => Ok(true),
        (Some(128), "", NOT_A_REPOSITORY) => Ok(false),
        _ => Err(io_error(GIT_PROBE_INVALID)),
    }
}

fn create_prompt_dir(base: &Path) -> Result<PromptFileGuard> {
    let created = tempfile::Builder::new()
        .prefix(PROMPT_DIR_PREFIX)
        .tempdir_in(base)
        .map_err(|err| io_error(format!("grok prompt directory creation failed: {err}")))?;
    let path = created.keep();
    if vyane_core::securefile::IS_WINDOWS
        && let Err(err) =
            vyane_core::securefile::make_private(&path, Some(vyane_core::PRIVATE_DIR_MODE))
    {
        return Err(release_guard(PromptFileGuard::new(path), secure_io(err)));
    }
    Ok(PromptFileGuard::new(path))
}

fn ensure_prompt_dir_outside_declared(dir: &Path, roots: &[PathBuf]) -> Result<()> {
    let resolved = resolve_path(dir)
        .map_err(|err| io_error(format!("Cannot verify grok prompt location: {err}")))?;
    for root in roots {
        if declared_worktree_contains(root, &resolved) {
            return Err(io_error(OUTSIDE_DECLARED_WORKTREE));
        }
    }
    Ok(())
}

fn git_probe_env(child_env: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut env = child_env.clone();
    remove_env_ignore_ascii_case(&mut env, WINDOWS_GIT_ENV_REMOVALS);
    remove_env_ignore_ascii_case(&mut env, &["LC_ALL", "LANG"]);
    env.insert("LC_ALL".to_string(), "C".to_string());
    env.insert("LANG".to_string(), "C".to_string());
    env
}

fn find_git(probe_env: &BTreeMap<String, String>) -> Option<PathBuf> {
    let path_value = probe_env
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("PATH"))
        .map(|(_, value)| std::ffi::OsString::from(value))
        .or_else(|| std::env::var_os("PATH"))?;
    find_git_in_path(&path_value, probe_env)
}

#[cfg(windows)]
fn find_git_in_path(path_value: &OsStr, probe_env: &BTreeMap<String, String>) -> Option<PathBuf> {
    let extensions = windows_path_extensions(probe_env);
    for dir in std::env::split_paths(path_value) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        for extension in &extensions {
            let candidate = dir.join(format!("git{extension}"));
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

#[cfg(windows)]
fn windows_path_extensions(probe_env: &BTreeMap<String, String>) -> Vec<String> {
    let raw = probe_env
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("PATHEXT"))
        .map(|(_, value)| value.clone())
        .or_else(|| std::env::var("PATHEXT").ok());
    let mut extensions = Vec::new();
    if let Some(raw) = raw {
        for part in raw.split(';') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            if let Some(stripped) = part.strip_prefix('.') {
                extensions.push(format!(".{stripped}"));
            } else {
                extensions.push(format!(".{part}"));
            }
        }
    }
    for required in [".exe", ".cmd", ".bat", ".com"] {
        if !extensions
            .iter()
            .any(|extension| extension.eq_ignore_ascii_case(required))
        {
            extensions.push(required.to_string());
        }
    }
    extensions
}

#[cfg(not(windows))]
fn find_git_in_path(path_value: &OsStr, _probe_env: &BTreeMap<String, String>) -> Option<PathBuf> {
    for dir in std::env::split_paths(path_value) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let candidate = dir.join("git");
        if unix_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

#[cfg(all(not(windows), unix))]
fn unix_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .map(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

#[cfg(all(not(windows), not(unix)))]
fn unix_executable_file(_path: &Path) -> bool {
    false
}

async fn prompt_dir_inside_physical_worktree(
    dir: &Path,
    child_env: &BTreeMap<String, String>,
) -> Result<bool> {
    let probe_env = git_probe_env(child_env);
    let Some(git_bin) = find_git(&probe_env) else {
        return Err(io_error(GIT_NOT_FOUND));
    };
    let mut command = tokio::process::Command::new(&git_bin);
    command
        .arg("-C")
        .arg(dir)
        .args(["rev-parse", "--is-inside-work-tree"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_clear()
        .envs(&probe_env)
        .kill_on_drop(true);
    match tokio::time::timeout(
        Duration::from_secs(GIT_PROBE_TIMEOUT_SECS),
        command.output(),
    )
    .await
    {
        Err(_elapsed) => Err(io_error(GIT_PROBE_TIMEOUT)),
        Ok(Err(_spawn)) => Err(io_error(GIT_PROBE_UNAVAILABLE)),
        Ok(Ok(output)) => classify_git_worktree_probe(
            output.status.code(),
            &String::from_utf8_lossy(&output.stdout),
            &String::from_utf8_lossy(&output.stderr),
        ),
    }
}

fn bound_text(text: &str) -> String {
    const LIMIT: usize = 200;
    if text.chars().count() <= LIMIT {
        return text.to_string();
    }
    let tail: String = text
        .chars()
        .rev()
        .take(LIMIT)
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    format!("...{tail}")
}

#[async_trait]
impl Harness for GrokBuildHarness {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Other(KIND.into())
    }

    async fn available(&self) -> bool {
        crate::probe::binary_available(&self.bin).await
    }

    async fn run(&self, job: HarnessJob, cancel: CancellationToken) -> Result<HarnessOutcome> {
        self.run_mode(job, cancel, None).await
    }

    async fn run_stream(
        &self,
        job: HarnessJob,
        cancel: CancellationToken,
        on_event: Box<dyn FnMut(HarnessStreamEvent) + Send + Sync>,
    ) -> Result<HarnessOutcome> {
        let mut on_event = on_event;
        let sink: LineSink = Box::new(move |line: &str| {
            for event in crate::agent_stream::parse_line(line) {
                on_event(event);
            }
        });
        self.run_mode(job, cancel, Some(sink)).await
    }
}

impl GrokBuildHarness {
    /// One run. `sink` is `Some` for a streaming run, which forces
    /// `--output-format stream-json` and classifies from the last result line.
    async fn run_mode(
        &self,
        job: HarnessJob,
        cancel: CancellationToken,
        sink: Option<LineSink>,
    ) -> Result<HarnessOutcome> {
        let host = current_prompt_host();
        let mut launch = build_launch(&job, host)?;
        let stream = sink.is_some();
        if stream {
            force_stream_format(&mut launch.args);
        }
        let prepared = self.prepare_child(&job, host)?;
        if host == PromptHost::Windows {
            launch.cwd = prepared.cwd.clone();
            return self.run_windows(&job, launch, prepared, cancel, sink).await;
        }

        let stdin = delivered_prompt(&job);
        assert_prompt_not_in_argv(&launch.args, &stdin)?;
        tracing::debug!(
            harness = KIND,
            stream,
            argc = launch.args.len(),
            env_keys = %env_key_list(&prepared.env),
            "spawning grok-build harness"
        );

        let control = RunControl::new(cancel, job.timeout, None);
        let result = match sink {
            None => {
                run_capture_with_stdin(
                    &self.bin,
                    &launch.args,
                    launch.cwd.as_deref(),
                    &prepared.env,
                    control,
                    stdin.as_bytes(),
                )
                .await?
            }
            Some(sink) => {
                run_stream_capture_with_stdin(
                    &self.bin,
                    &launch.args,
                    launch.cwd.as_deref(),
                    &prepared.env,
                    control,
                    sink,
                    stdin.as_bytes(),
                )
                .await?
            }
        };

        self.classify_result(result, stream)
    }

    async fn run_windows(
        &self,
        job: &HarnessJob,
        launch: Launch,
        prepared: PreparedChild,
        cancel: CancellationToken,
        sink: Option<LineSink>,
    ) -> Result<HarnessOutcome> {
        let base = self
            .prompt_temp_base
            .clone()
            .unwrap_or_else(std::env::temp_dir);
        let mut guard = create_prompt_dir(&base)?;
        let dir = guard
            .dir()
            .map(Path::to_path_buf)
            .ok_or_else(|| io_error("grok prompt directory was lost"))?;
        if let Err(err) = ensure_prompt_dir_outside_declared(&dir, &prepared.declared_worktrees) {
            return Err(release_guard(guard, err));
        }
        match prompt_dir_inside_physical_worktree(&dir, &prepared.env).await {
            Ok(false) => {}
            Ok(true) => return Err(release_guard(guard, io_error(OUTSIDE_EVERY_WORKTREE))),
            Err(err) => return Err(release_guard(guard, err)),
        }
        let prompt = delivered_prompt(job);
        let path = match write_prompt_file(&dir, &prompt) {
            Ok(path) => path,
            Err(err) => return Err(release_guard(guard, err)),
        };
        guard.set_file(path.clone());
        let args = match replace_posix_prompt_file(&launch.args, &path_display(&path)) {
            Ok(args) => args,
            Err(err) => return Err(release_guard(guard, err)),
        };
        if let Err(err) = assert_prompt_not_in_argv(&args, &job.prompt)
            .and_then(|()| assert_prompt_not_in_argv(&args, &prompt))
        {
            return Err(release_guard(guard, err));
        }

        tracing::debug!(
            harness = KIND,
            argc = args.len(),
            env_keys = %env_key_list(&prepared.env),
            "spawning grok-build harness"
        );

        // `spawn::run_capture` is compiled only for Unix tests. The production
        // null-stdin path is the same capture with no pinned workdir.
        let stream = sink.is_some();
        let control = RunControl::new(cancel, job.timeout, None);
        let captured = match sink {
            None => {
                crate::spawn::run_capture_with_pinned(
                    &self.bin,
                    &args,
                    launch.cwd.as_deref(),
                    None,
                    &prepared.env,
                    control,
                )
                .await
            }
            Some(sink) => {
                run_stream_capture_with_pinned(
                    &self.bin,
                    &args,
                    launch.cwd.as_deref(),
                    None,
                    &prepared.env,
                    control,
                    sink,
                )
                .await
            }
        };
        let captured = match captured {
            Ok(result) => result,
            Err(err) => return Err(release_guard(guard, err)),
        };
        let classified = self.classify_result(captured, stream);
        match guard.cleanup() {
            Ok(()) => classified,
            Err(err) => Err(io_error(format!("grok prompt cleanup failed: {err}"))),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use vyane_core::env::{EnvPolicy, InheritMode};
    use vyane_core::target::{AuthMaterial, AuthStyle, ModelId, Protocol, Secret};
    use vyane_core::task::{GenParams, HarnessLifecycleReporter};

    fn job(prompt: &str) -> HarnessJob {
        HarnessJob {
            prompt: prompt.into(),
            model: ModelId::new(""),
            protocol: Protocol::OpenaiResponses,
            endpoint: None,
            params: GenParams::default(),
            workdir: None,
            sandbox: Sandbox::Write,
            resume: None,
            env: EnvPolicy::scrubbed(),
            timeout: None,
            harness_lifecycle_reporter: None,
        }
    }

    fn posix_args(sample: &HarnessJob) -> Vec<String> {
        build_launch(sample, PromptHost::Posix).unwrap().args
    }

    #[test]
    fn kind_token_is_grok_build() {
        assert_eq!(
            GrokBuildHarness::new().kind(),
            HarnessKind::Other("grok-build".into())
        );
        assert_eq!(GrokBuildHarness::new().kind().as_str(), "grok-build");
    }

    #[test]
    fn read_only_is_rejected_before_argv_even_with_a_sandbox_profile() {
        let mut sample = job("hello");
        sample.sandbox = Sandbox::ReadOnly;
        sample.endpoint = Some(Endpoint {
            base_url: "https://endpoint.example".into(),
            auth: Some(AuthMaterial {
                style: AuthStyle::Bearer,
                secret: Secret::new("must-not-matter"),
            }),
        });
        sample
            .params
            .extra
            .insert("sandbox_profile".into(), Value::String("read-only".into()));
        let err = build_launch(&sample, PromptHost::Posix).unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(err.message.contains("read-only"), "{}", err.message);
        assert!(err.message.contains("not started"), "{}", err.message);
        assert!(!err.message.contains("must-not-matter"));
        assert!(!err.message.contains("https://endpoint.example"));
    }

    #[test]
    fn windows_write_and_full_inject_always_approve_once() {
        for sandbox in [Sandbox::Write, Sandbox::Full] {
            let mut sample = job("hello");
            sample.sandbox = sandbox;
            let windows = build_launch(&sample, PromptHost::Windows).unwrap().args;
            assert_eq!(
                windows
                    .iter()
                    .filter(|arg| *arg == "--always-approve")
                    .count(),
                1,
                "{windows:?}"
            );
            assert!(
                windows
                    .windows(2)
                    .any(|pair| pair == ["--prompt-file", "/dev/stdin"])
            );

            for key in ["always_approve", "always-approve"] {
                let mut explicit = job("hello");
                explicit.sandbox = sandbox;
                explicit.params.extra.insert(key.into(), Value::Bool(true));
                let args = build_launch(&explicit, PromptHost::Windows).unwrap().args;
                assert_eq!(
                    args.iter().filter(|arg| *arg == "--always-approve").count(),
                    1,
                    "{key} {args:?}"
                );
            }

            let posix = build_launch(&sample, PromptHost::Posix).unwrap().args;
            assert!(!posix.iter().any(|arg| arg == "--always-approve"));
        }
    }

    #[test]
    fn windows_refuses_a_non_true_always_approve_before_spawn() {
        let rejected = [
            ("always_approve", Value::Bool(false)),
            ("always-approve", Value::Bool(false)),
            ("always_approve", Value::Null),
            ("always_approve", Value::String("false".into())),
            ("always_approve", Value::String("-no".into())),
            ("always_approve", Value::from(0)),
        ];
        for sandbox in [Sandbox::Write, Sandbox::Full] {
            for (key, value) in &rejected {
                let mut sample = job("hello");
                sample.sandbox = sandbox;
                sample
                    .params
                    .extra
                    .insert((*key).to_string(), value.clone());
                let err = build_launch(&sample, PromptHost::Windows).unwrap_err();
                assert_eq!(err.kind, ErrorKind::Unsupported, "{key} {value}");
                assert_eq!(err.message, WINDOWS_ALWAYS_APPROVE_REQUIRED);

                let posix = build_launch(&sample, PromptHost::Posix);
                assert!(posix.is_ok(), "{key} {value} {posix:?}");
            }
        }
    }

    #[test]
    fn read_only_is_rejected_on_posix_and_windows() {
        for host in [PromptHost::Posix, PromptHost::Windows] {
            let mut sample = job("hello");
            sample.sandbox = Sandbox::ReadOnly;
            sample
                .params
                .extra
                .insert("always_approve".into(), Value::Bool(true));
            let err = build_launch(&sample, host).unwrap_err();
            assert_eq!(err.kind, ErrorKind::Unsupported);
            assert!(err.message.contains("read-only"), "{}", err.message);
            assert!(err.message.contains("not started"), "{}", err.message);
        }
    }

    #[test]
    fn endpoint_auth_and_base_url_are_rejected_on_write_and_full() {
        for sandbox in [Sandbox::Write, Sandbox::Full] {
            let mut native = job("hello");
            native.sandbox = sandbox;
            native.endpoint = Some(Endpoint {
                base_url: String::new(),
                auth: None,
            });
            assert!(
                posix_args(&native)
                    .windows(2)
                    .any(|pair| pair == ["--prompt-file", "/dev/stdin"])
            );
            let windows = build_launch(&native, PromptHost::Windows).unwrap().args;
            assert!(
                windows
                    .windows(2)
                    .any(|pair| pair == ["--prompt-file", "/dev/stdin"])
            );
            assert!(windows.iter().any(|arg| arg == "--always-approve"));

            for base_url in ["https://endpoint.example", "  ", ""] {
                let mut sample = job("hello");
                sample.sandbox = sandbox;
                sample.endpoint = Some(Endpoint {
                    base_url: base_url.into(),
                    auth: Some(AuthMaterial {
                        style: AuthStyle::XApiKey,
                        secret: Secret::new("must-not-matter"),
                    }),
                });
                for host in [PromptHost::Posix, PromptHost::Windows] {
                    let err = build_launch(&sample, host).unwrap_err();
                    assert_eq!(
                        err.kind,
                        ErrorKind::Unsupported,
                        "{base_url:?} {sandbox} {host:?}"
                    );
                    assert!(err.message.contains("XAI_API_KEY"), "{}", err.message);
                    assert!(!err.message.contains("must-not-matter"));
                    assert!(!err.message.contains("https://endpoint.example"));
                }
            }
        }
    }

    #[test]
    fn write_and_full_share_the_posix_json_argv_and_keep_the_prompt_off_it() {
        for sandbox in [Sandbox::Write, Sandbox::Full] {
            for prompt in ["--always-approve", "--sandbox", "-m", "--", "answer"] {
                let mut sample = job(prompt);
                sample.sandbox = sandbox;
                let args = posix_args(&sample);
                assert_eq!(
                    args,
                    vec!["--prompt-file", "/dev/stdin", "--output-format", "json"]
                );
                assert!(
                    !args
                        .iter()
                        .any(|arg| arg == prompt && prompt.starts_with('-'))
                );
                assert!(!args.iter().any(|arg| arg == "--permission-mode"));
                assert!(!args.iter().any(|arg| arg == "--always-approve"));
                assert!(!args.iter().any(|arg| arg == "--sandbox"));
                assert!(!args.iter().any(|arg| arg == "XAI_API_KEY"));
            }
        }
    }

    #[test]
    fn argv_passes_model_effort_resume_and_explicit_sandbox_profile() {
        let mut sample = job("answer\nthis");
        sample.model = ModelId::new("grok-4.7");
        sample.workdir = Some("/work/tree".into());
        sample.resume = Some("session-1".into());
        sample.params.effort = Some(Effort::High);
        sample.params.temperature = Some(0.2);
        sample.sandbox = Sandbox::Full;
        sample
            .params
            .extra
            .insert("sandbox_profile".into(), Value::String("workspace".into()));
        sample
            .params
            .extra
            .insert("model".into(), Value::String("other-model".into()));

        let launch = build_launch(&sample, PromptHost::Posix).unwrap();
        assert_eq!(launch.cwd.unwrap().as_os_str(), "/work/tree");
        assert_eq!(
            launch.args,
            vec![
                "--prompt-file",
                "/dev/stdin",
                "--output-format",
                "json",
                "-m",
                "grok-4.7",
                "--reasoning-effort",
                "high",
                "--sandbox",
                "workspace",
                "--resume",
                "session-1",
            ]
        );
        assert!(!launch.args.iter().any(|arg| arg == "--model"));
        assert!(!launch.args.iter().any(|arg| arg == "other-model"));
        assert!(!launch.args.iter().any(|arg| arg == "answer\nthis"));
    }

    #[test]
    fn extra_reasoning_overrides_effort_and_false_omits_it() {
        let mut sample = job("hello");
        sample.params.effort = Some(Effort::Low);
        sample
            .params
            .extra
            .insert("reasoning_effort".into(), Value::String("max".into()));
        assert!(
            posix_args(&sample)
                .windows(2)
                .any(|pair| pair == ["--reasoning-effort", "max"])
        );

        sample
            .params
            .extra
            .insert("reasoning_effort".into(), Value::Bool(false));
        assert!(
            !posix_args(&sample)
                .iter()
                .any(|arg| arg == "--reasoning-effort")
        );
    }

    #[test]
    fn passthrough_skips_identity_view_keys_and_flag_like_values() {
        let mut sample = job("hello");
        let extra = &mut sample.params.extra;
        extra.insert("max_turns".into(), Value::from(3));
        extra.insert("fast".into(), Value::Bool(true));
        extra.insert("disabled".into(), Value::Bool(false));
        extra.insert("note".into(), Value::String("-injected".into()));
        extra.insert("run_id".into(), Value::String("run-1".into()));
        extra.insert("owner_user_id".into(), Value::String("owner".into()));
        extra.insert("bound-owner".into(), Value::String("bound".into()));
        extra.insert(
            VIEW_DBUS_SOCKET_KEY.into(),
            Value::String("/tmp/bus".into()),
        );
        extra.insert(
            VIEW_HIDE_PATHS_KEY.into(),
            Value::Array(vec![Value::String("/tmp/hidden".into())]),
        );
        extra.insert(
            "tag".into(),
            Value::Array(vec![
                Value::String("kept".into()),
                Value::String("-dropped".into()),
                Value::Null,
                Value::Bool(false),
            ]),
        );
        extra.insert("provider".into(), Value::String("grok-build".into()));

        let args = posix_args(&sample);
        assert!(args.windows(2).any(|pair| pair == ["--max-turns", "3"]));
        assert!(args.iter().any(|arg| arg == "--fast"));
        assert!(args.windows(2).any(|pair| pair == ["--tag", "kept"]));
        assert!(args.windows(2).any(|pair| pair == ["--tag", "False"]));
        for forbidden in [
            "--disabled",
            "-injected",
            "--run-id",
            "--owner-user-id",
            "--bound-owner",
            "--readonly-view-dbus-socket",
            "--readonly-view-hide-paths",
            "/tmp/bus",
            "/tmp/hidden",
            "--provider",
            "grok-build",
            "--permission-mode",
            "--always-approve",
        ] {
            assert!(
                !args.iter().any(|arg| arg == forbidden),
                "{forbidden} in {args:?}"
            );
        }
    }

    #[test]
    fn prompt_leaks_in_argv_are_refused_for_short_and_long_prompts() {
        let mut short = job("answer this");
        short
            .params
            .extra
            .insert("note".into(), Value::String("answer this".into()));
        let err = build_launch(&short, PromptHost::Posix).unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(err.message.contains("argv token"), "{}", err.message);
        assert!(!err.message.contains("answer this"));

        let long = "x".repeat(EMBEDDED_PROMPT_MIN_CHARS);
        let mut embedded = job(&long);
        embedded.params.extra.insert(
            "body".into(),
            Value::String(format!("prefix {long} suffix")),
        );
        let err = build_launch(&embedded, PromptHost::Posix).unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(!err.message.contains(&long));
    }

    #[test]
    fn object_extra_is_refused_without_copying_the_value() {
        let mut sample = job("hello");
        sample.params.extra.insert(
            "nested".into(),
            serde_json::json!({"token": "must-not-matter"}),
        );
        let err = build_launch(&sample, PromptHost::Posix).unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(err.message.contains("nested"), "{}", err.message);
        assert!(!err.message.contains("must-not-matter"));
    }

    #[test]
    fn lifecycle_reporter_is_rejected_before_spawn() {
        let mut sample = job("hello");
        sample.harness_lifecycle_reporter = Some(HarnessLifecycleReporter::new(|_| Ok(())));
        let err = build_launch(&sample, PromptHost::Posix).unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(err.message.contains("stdin"), "{}", err.message);
    }

    #[test]
    fn build_env_removes_xai_api_key_from_inherit_and_injection() {
        let parent = vec![
            ("PATH".to_string(), "/usr/bin".to_string()),
            ("HOME".to_string(), "/tmp/home".to_string()),
            ("XAI_API_KEY".to_string(), "parent-metered".to_string()),
            ("OTHER".to_string(), "kept".to_string()),
        ];
        let harness =
            GrokBuildHarness::with_binary_and_parent_env_for_tests("grok", parent.clone());

        let scrubbed = harness
            .prepare_child(&job("hello"), PromptHost::Posix)
            .unwrap()
            .env;
        assert_eq!(scrubbed.get("PATH").map(String::as_str), Some("/usr/bin"));
        assert_eq!(scrubbed.get("HOME").map(String::as_str), Some("/tmp/home"));
        assert!(!scrubbed.contains_key("XAI_API_KEY"));
        assert!(!scrubbed.contains_key("OTHER"));
        assert!(
            !scrubbed
                .values()
                .any(|value| value.contains("parent-metered"))
        );

        let mut full = job("hello");
        full.env.mode = InheritMode::Full;
        full.env
            .inject
            .insert("XAI_API_KEY".into(), Secret::new("injected-metered"));
        full.env
            .inject
            .insert("EXPLICIT_CHILD".into(), Secret::new("yes"));
        let inherited = harness.prepare_child(&full, PromptHost::Posix).unwrap().env;
        assert_eq!(inherited.get("OTHER").map(String::as_str), Some("kept"));
        assert_eq!(
            inherited.get("EXPLICIT_CHILD").map(String::as_str),
            Some("yes")
        );
        assert!(!inherited.contains_key("XAI_API_KEY"));
        assert!(
            !inherited
                .values()
                .any(|value| value.contains("parent-metered"))
        );
        assert!(
            !inherited
                .values()
                .any(|value| value.contains("injected-metered"))
        );
    }

    #[test]
    fn parse_pretty_document_among_logs_keeps_text_session_and_raw_usage() {
        let stdout = "\
banner\n\
{\n\
  \"text\": \"line1\\nline2\",\n\
  \"stopReason\": \"end_turn\",\n\
  \"sessionId\": \"session-1\",\n\
  \"thought\": \"hidden\",\n\
  \"usage\": {\n\
    \"input_tokens\": 10,\n\
    \"output_tokens\": 4,\n\
    \"reasoning_tokens\": 3,\n\
    \"total_tokens\": 20,\n\
    \"cache_read_input_tokens\": 7,\n\
    \"cache_creation_input_tokens\": 2\n\
  },\n\
  \"total_cost_usd\": 0.01,\n\
  \"modelUsage\": {\"grok-4.7-build\": {\"input_tokens\": 10}}\n\
}\n\
after\n";
        let stderr = "info ParseFile { path: \"x\" }\n";
        let parsed = parse_grok_output(stdout, stderr);
        assert_eq!(parsed.text, "line1\nline2");
        assert_eq!(parsed.session_id.as_deref(), Some("session-1"));
        assert!(parsed.error_text.is_empty(), "{}", parsed.error_text);
        let usage = parsed.usage.unwrap();
        assert_eq!(usage.input_tokens, 10);
        assert_eq!(usage.output_tokens, 4);
        assert_eq!(usage.reasoning_tokens, Some(3));
        assert_eq!(usage.cached_input_tokens, Some(7));
    }

    #[test]
    fn parse_uses_a_stderr_document_when_stdout_has_none() {
        let stdout = "banner only\n";
        let stderr = "{\"text\":\"from stderr\",\"sessionId\":\"s\"}\n";
        let parsed = parse_grok_output(stdout, stderr);
        assert_eq!(parsed.text, "from stderr");
        assert_eq!(parsed.session_id.as_deref(), Some("s"));
        assert!(parsed.error_text.is_empty());
    }

    #[test]
    fn parse_skips_a_broken_brace_line_and_keeps_the_later_object() {
        let stdout = "{not json\n{\"text\":\"kept\",\"stopReason\":\"end_turn\"}\n";
        let parsed = parse_grok_output(stdout, "");
        assert_eq!(parsed.text, "kept");
        assert!(parsed.error_text.is_empty());
    }

    #[test]
    fn parse_failure_paths_match_the_document_contract() {
        let cancelled = parse_grok_output(
            r#"{"text":"partial","stopReason":"cancelled","sessionId":"s"}"#,
            "",
        );
        assert_eq!(cancelled.error_text, GROK_RUN_CANCELLED);
        assert_eq!(cancelled.text, "partial");

        let errored = parse_grok_output(r#"{"text":"nope","error":"boom"}"#, "");
        assert_eq!(errored.error_text, "boom");

        let object_error = parse_grok_output(r#"{"text":"nope","error":{"code":7}}"#, "");
        assert!(
            object_error.error_text.contains("code"),
            "{}",
            object_error.error_text
        );

        let empty = parse_grok_output(r#"{"text":"","stopReason":"end_turn"}"#, "");
        assert!(empty.text.is_empty());
        assert!(empty.error_text.is_empty());

        let missing = parse_grok_output("error: auth failed\n", "log { brace }\n");
        assert_eq!(missing.error_text, NO_RESULT_DOCUMENT);
        assert!(missing.text.contains("error: auth failed"));
        assert!(missing.usage.is_none());
    }

    #[test]
    fn parse_auth_refresh_failure_replaces_the_error_only_when_both_markers_match() {
        let lines = "\
{\"text\":\"\"}\n\
\u{1b}[31mfailed auth lock: Read-only file system (os error 30)\u{1b}[0m\n\
\u{1b}[0mNo auth credentials\u{1b}[0m\n"
            .to_string();
        let parsed = parse_grok_output(&lines, "");
        assert_eq!(parsed.error_text, GROK_READONLY_AUTH_REFRESH_FAILURE);

        let one_marker = parse_grok_output("{\"text\":\"\"}\nNo auth credentials\n", "");
        assert!(
            one_marker.error_text.is_empty(),
            "{}",
            one_marker.error_text
        );

        let with_answer = parse_grok_output(
            "{\"text\":\"kept\"}\nauth lock Read-only file system\nNo auth credentials\n",
            "",
        );
        assert_eq!(with_answer.text, "kept");
        assert!(
            with_answer.error_text.is_empty(),
            "{}",
            with_answer.error_text
        );
    }

    #[test]
    fn usage_ignores_an_all_zero_object_and_does_not_fold_cache_into_input() {
        let zero = parse_grok_output(
            r#"{"text":"ok","usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0,"cache_read_input_tokens":4}}"#,
            "",
        );
        assert!(zero.usage.is_none());

        let only_total = parse_grok_output(
            r#"{"text":"ok","usage":{"total_tokens":9,"cache_creation_input_tokens":5}}"#,
            "",
        );
        let usage = only_total.usage.unwrap();
        assert_eq!(usage.input_tokens, 0);
        assert_eq!(usage.output_tokens, 0);
        assert_eq!(usage.cached_input_tokens, None);

        let numeric_strings = parse_grok_output(
            r#"{"text":"ok","usage":{"input_tokens":" 12 ","output_tokens":true,"reasoning_tokens":"nope"}}"#,
            "",
        );
        let usage = numeric_strings.usage.unwrap();
        assert_eq!(usage.input_tokens, 12);
        assert_eq!(usage.output_tokens, 1);
        assert_eq!(usage.reasoning_tokens, Some(0));
    }

    #[test]
    fn empty_model_resume_and_output_format_are_omitted() {
        let mut sample = job("");
        sample.model = ModelId::new("");
        sample.resume = Some(String::new());
        sample.workdir = Some(PathBuf::new());
        sample
            .params
            .extra
            .insert("output_format".into(), Value::String(String::new()));
        let launch = build_launch(&sample, PromptHost::Posix).unwrap();
        assert_eq!(launch.args, vec!["--prompt-file", "/dev/stdin"]);
        assert!(launch.cwd.is_none());
        assert!(!launch.args.iter().any(|arg| arg == "--output-format"));
        assert!(!launch.args.iter().any(|arg| arg == "--resume"));
        assert!(!launch.args.iter().any(|arg| arg == "-m"));
    }

    #[test]
    fn replace_posix_prompt_file_replaces_the_first_pair_only() {
        let args = vec![
            "--output-format".to_string(),
            "json".to_string(),
            "--prompt-file".to_string(),
            "/dev/stdin".to_string(),
            "--prompt-file".to_string(),
            "/dev/stdin".to_string(),
            "--resume".to_string(),
            "id".to_string(),
        ];
        let replaced = replace_posix_prompt_file(&args, r"C:\temp\vyane-grok-prompt.txt").unwrap();
        assert_eq!(
            replaced,
            vec![
                "--output-format",
                "json",
                "--prompt-file",
                r"C:\temp\vyane-grok-prompt.txt",
                "--prompt-file",
                "/dev/stdin",
                "--resume",
                "id",
            ]
        );
        let err =
            replace_posix_prompt_file(&["--output-format".to_string(), "json".to_string()], "x")
                .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Io);
        assert!(
            err.message.contains("--prompt-file /dev/stdin"),
            "{}",
            err.message
        );
    }

    #[test]
    fn prompt_file_bytes_normalizes_newlines_and_keeps_utf8() {
        let bytes = prompt_file_bytes("新建 b.txt\r\n写 done\r然后只回复 ok\n");
        assert_eq!(bytes, "新建 b.txt\n写 done\n然后只回复 ok\n".as_bytes());
        assert!(!bytes.contains(&b'\r'));
    }

    #[test]
    fn classify_git_worktree_probe_requires_a_clear_outside_answer() {
        let not_repo = "fatal: not a git repository (or any of the parent directories): .git\n";
        let extra = "\
fatal: not a git repository (or any of the parent directories): .git
error: config unreadable";
        let cases = [
            (Some(0), "false\n", "", Some(false)),
            (Some(0), "true\n", "", Some(true)),
            (Some(0), "unknown\n", "", None),
            (Some(0), "false\n", "error: config unreadable", None),
            (
                Some(128),
                "",
                "fatal: not a git repository: missing.git",
                None,
            ),
            (Some(128), "", "error: permission denied", None),
            (Some(128), "", not_repo, Some(false)),
            (Some(1), "", not_repo, None),
            (Some(128), "", extra, None),
            (None, "false\n", "", None),
        ];
        for (code, stdout, stderr, expected) in cases {
            let result = classify_git_worktree_probe(code, stdout, stderr);
            match expected {
                Some(inside) => {
                    assert_eq!(result.unwrap(), inside, "{code:?} {stdout:?} {stderr:?}");
                }
                None => {
                    let err = result.unwrap_err();
                    assert_eq!(err.kind, ErrorKind::Io);
                    assert_eq!(err.message, GIT_PROBE_INVALID);
                }
            }
        }
    }

    #[test]
    fn declared_worktree_containment_uses_path_components() {
        let root = PathBuf::from("temp");
        let nested = PathBuf::from("temp").join("child");
        let sibling = PathBuf::from("temp2");
        assert!(declared_worktree_contains_with(&root, &root, false));
        assert!(declared_worktree_contains_with(&root, &nested, false));
        assert!(!declared_worktree_contains_with(&root, &sibling, false));
        assert!(!declared_worktree_contains_with(&nested, &root, false));

        let upper = PathBuf::from("Temp");
        let mixed = PathBuf::from("temp").join("Child");
        assert!(declared_worktree_contains_with(&upper, &mixed, true));
        assert!(!declared_worktree_contains_with(&upper, &mixed, false));
    }

    #[cfg(windows)]
    #[test]
    fn declared_worktree_containment_is_case_insensitive_on_windows() {
        let root = PathBuf::from(r"C:\Users");
        let nested = PathBuf::from(r"c:\users\work");
        let sibling = PathBuf::from(r"C:\temp2");
        let prefix = PathBuf::from(r"C:\temp");
        assert!(declared_worktree_contains(&root, &nested));
        assert!(declared_worktree_contains(
            &prefix,
            &PathBuf::from(r"C:\temp\child")
        ));
        assert!(!declared_worktree_contains(&prefix, &sibling));
        assert!(declared_worktree_contains(
            &prefix,
            &PathBuf::from(r"C:\temp")
        ));
    }

    #[test]
    fn write_prompt_file_is_private_utf8_lf_and_refuses_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let prompt = "新建 b.txt\r\n写 done\r然后只回复 ok";
        let path = write_prompt_file(dir.path(), prompt).unwrap();
        assert_eq!(
            path.file_name().and_then(|name| name.to_str()),
            Some(WINDOWS_PROMPT_NAME)
        );
        let data = std::fs::read(&path).unwrap();
        assert_eq!(data, "新建 b.txt\n写 done\n然后只回复 ok".as_bytes());
        assert!(!data.contains(&b'\r'));
        let problem = vyane_core::securefile::private_problem(
            vyane_core::SecureTarget::Path(&path),
            None,
            true,
        )
        .unwrap();
        assert!(problem.is_none(), "{problem:?}");
        let err = write_prompt_file(dir.path(), "again").unwrap_err();
        assert_eq!(err.kind, ErrorKind::Io);
        assert_eq!(std::fs::read(&path).unwrap(), data);
    }

    #[test]
    fn prompt_file_guard_deletes_the_file_and_directory_on_drop() {
        let base = tempfile::tempdir().unwrap();
        let dir = tempfile::Builder::new()
            .prefix(PROMPT_DIR_PREFIX)
            .tempdir_in(base.path())
            .unwrap()
            .keep();
        let file = dir.join(WINDOWS_PROMPT_NAME);
        std::fs::write(&file, b"secret").unwrap();
        let guard = PromptFileGuard {
            dir: Some(dir.clone()),
            file: Some(file.clone()),
        };
        drop(guard);
        assert!(!file.exists());
        assert!(!dir.exists());
    }

    #[test]
    fn windows_child_env_removes_git_location_and_sets_pwd() {
        let root = tempfile::tempdir().unwrap();
        let work = root.path().join("Repo");
        let other = root.path().join("other");
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&other).unwrap();
        let parent = vec![
            ("PATH".to_string(), "/usr/bin".to_string()),
            ("HOME".to_string(), "/tmp/home".to_string()),
            ("XAI_API_KEY".to_string(), "parent-key".to_string()),
            ("xai_api_key".to_string(), "parent-key-2".to_string()),
            ("GIT_DIR".to_string(), "/meta".to_string()),
            ("git_work_tree".to_string(), other.display().to_string()),
            ("Git_Index_File".to_string(), "/index".to_string()),
            ("GIT_OBJECT_DIRECTORY".to_string(), "/objects".to_string()),
            (
                "git_alternate_object_directories".to_string(),
                "/alt".to_string(),
            ),
            ("GIT_COMMON_DIR".to_string(), "/common".to_string()),
            (
                "GIT_CEILING_DIRECTORIES".to_string(),
                "/ceiling".to_string(),
            ),
            (
                "GIT_DISCOVERY_ACROSS_FILESYSTEM".to_string(),
                "1".to_string(),
            ),
            ("git_implicit_work_tree".to_string(), "0".to_string()),
            ("pwd".to_string(), "/old".to_string()),
            ("OTHER".to_string(), "kept".to_string()),
            ("GIT_WORK_TREE".to_string(), String::new()),
        ];
        let harness =
            GrokBuildHarness::with_binary_and_parent_env_for_tests("grok", parent.clone());
        let mut sample = job("hello");
        sample.env.mode = InheritMode::Full;
        sample.workdir = Some(work.clone());
        sample
            .env
            .inject
            .insert("Git_Work_Tree".into(), Secret::new("../other"));
        sample
            .env
            .inject
            .insert("XAI_API_KEY".into(), Secret::new("injected-key"));
        sample
            .env
            .inject
            .insert("git_dir".into(), Secret::new("/injected-meta"));

        let windows = harness.prepare_child(&sample, PromptHost::Windows).unwrap();
        for key in windows.env.keys() {
            assert!(!key.eq_ignore_ascii_case(ENV_API_KEY), "kept {key}");
            for name in WINDOWS_GIT_ENV_REMOVALS {
                assert!(!key.eq_ignore_ascii_case(name), "kept {key}");
            }
        }
        assert!(
            !windows
                .env
                .values()
                .any(|value| value.contains("parent-key") || value.contains("injected-key"))
        );
        let resolved = resolve_path(&work).unwrap();
        let resolved_text = path_display(&resolved);
        let pwd = windows.env.get("PWD").map(String::as_str);
        assert_eq!(pwd, Some(resolved_text.as_str()));
        assert!(pwd.is_some_and(|value| !value.starts_with(r"\\?\")));
        assert_eq!(
            windows
                .env
                .keys()
                .filter(|key| key.eq_ignore_ascii_case("PWD"))
                .count(),
            1
        );
        assert_eq!(windows.cwd.as_deref(), Some(resolved.as_path()));
        let resolved_other = resolve_path(&other).unwrap();
        assert!(
            windows
                .declared_worktrees
                .iter()
                .any(|root| root == &resolved_other),
            "{:?}",
            windows.declared_worktrees
        );
        assert_eq!(windows.env.get("OTHER").map(String::as_str), Some("kept"));

        let other_text = other.display().to_string();
        let posix = harness.prepare_child(&sample, PromptHost::Posix).unwrap();
        assert_eq!(posix.env.get("GIT_DIR").map(String::as_str), Some("/meta"));
        assert_eq!(
            posix.env.get("git_work_tree").map(String::as_str),
            Some(other_text.as_str())
        );
        assert_eq!(
            posix.env.get("git_dir").map(String::as_str),
            Some("/injected-meta")
        );
        assert_eq!(posix.env.get("pwd").map(String::as_str), Some("/old"));
        assert!(!posix.env.contains_key("PWD"));
        assert!(posix.declared_worktrees.is_empty());
        assert_eq!(posix.cwd.as_deref(), Some(work.as_path()));
        assert!(!posix.env.contains_key("XAI_API_KEY"));
        assert!(!posix.env.contains_key("xai_api_key"));
    }

    #[test]
    fn stream_exit_reads_the_last_result_line() {
        let stdout = concat!(
            "{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"x\"}]}}\n",
            "{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"result\":\"done\",\"session_id\":\"s-1\",\"usage\":{\"inputTokens\":7,\"outputTokens\":2}}\n",
        );
        let outcome =
            classify_stream_exit(0, stdout, "", std::time::Duration::from_millis(1)).unwrap();
        assert_eq!(outcome.text, "done");
        assert_eq!(outcome.native_session_id.as_deref(), Some("s-1"));
        assert_eq!(outcome.usage.unwrap().input_tokens, 7);
    }

    #[test]
    fn stream_exit_without_success_result_is_harness_failed() {
        let duration = std::time::Duration::from_millis(1);
        for stdout in [
            "",
            "{\"type\":\"assistant\"}\n",
            "{\"type\":\"result\",\"subtype\":\"error\",\"is_error\":true,\"result\":\"boom\"}\n",
            "{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"result\":\"\"}\n",
            "{\"type\":\"result\",\"subtype\":\"cancelled\",\"result\":\"stopped\"}\n",
        ] {
            let err = classify_stream_exit(0, stdout, "", duration).unwrap_err();
            assert_eq!(err.kind, ErrorKind::HarnessFailed, "{stdout:?}");
        }
        let err = classify_stream_exit(2, "", "bad flag", duration).unwrap_err();
        assert_eq!(err.kind, ErrorKind::HarnessFailed);
        // A failed stream must not echo tool output from earlier lines.
        let leaky = "{\"type\":\"tool_call\",\"subtype\":\"completed\",\"tool_call\":{\"function\":{\"name\":\"read_file\",\"result\":{\"success\":{\"content\":\"PRIVATE-FILE-BODY\"}}}}}\n";
        let err = classify_stream_exit(1, leaky, "", duration).unwrap_err();
        assert!(
            !err.message.contains("PRIVATE-FILE-BODY"),
            "{}",
            err.message
        );
    }

    #[test]
    fn stream_format_replaces_the_one_round_format() {
        let mut args = vec![
            "--prompt-file".to_string(),
            "/dev/stdin".to_string(),
            "--output-format".to_string(),
            "json".to_string(),
        ];
        force_stream_format(&mut args);
        assert_eq!(args[3], "stream-json");
        assert_eq!(args.len(), 4);
        let mut bare = vec!["--prompt-file".to_string(), "/dev/stdin".to_string()];
        force_stream_format(&mut bare);
        assert_eq!(&bare[2..], ["--output-format", "stream-json"]);
    }
}
