//! [`Harness`] for the Antigravity CLI (`agy`) — read-only turns only.
//!
//! On Linux, one headless turn is wrapped inside the bubblewrap read-only view
//! from [`crate::readonly_view`]:
//!
//! ```text
//! bwrap <read-only view> -- agy -p= --input-format stream-json
//!     --output-format stream-json --disable-slash-commands
//!     --model <id> [--effort low|medium|high] [--conversation <id>]
//!     --add-dir <workdir>
//! ```
//!
//! The prompt travels over stdin as one NDJSON line:
//! `{"event":"user","message":{"content":"<prompt>"}}\n`. `-p=` stays attached
//! as one argv token so the CLI's short-option parser does not consume the
//! following flag as the print prompt.
//!
//! * **Read-only only**: `Sandbox::Write` and `Sandbox::Full` are refused
//!   before spawn with [`ErrorKind::Unsupported`] on every platform.
//! * **Mandatory view (fail-closed)**: on Linux, `bwrap` and
//!   [`crate::readonly_view::readonly_view_prefix`] must succeed; missing
//!   `bwrap` or an invalid view fails closed and never falls back to bare
//!   `agy`. On non-Linux hosts (Windows and macOS), `run()` fails closed with
//!   [`ErrorKind::Unsupported`] because the bubblewrap view is Linux-only.
//! * **Strict option allowlist**: `model` must be explicit, non-empty,
//!   without leading/trailing whitespace, without `/` routing prefixes, and
//!   without a leading `-` (and must match the caller-configured
//!   `allowed_models` when set). `effort` accepts only `"low"`, `"medium"`, or
//!   `"high"`. Only private view options, `provider`, and identity keys are
//!   stripped from `params.extra`; any unknown key is refused before spawn.
//! * **No endpoint injection**: a non-empty `job.endpoint` (`base_url` or
//!   credentials) and `job.harness_lifecycle_reporter` are refused before
//!   spawn.
//!
//! Callers construct [`AgyHarness`] directly; it is not wired into the service
//! assembler or automatic routing, failover, or broadcast pools.

use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
#[cfg(any(target_os = "linux", test))]
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;
use vyane_core::error::{ErrorKind, Result, VyaneError};
use vyane_core::run::Usage;
use vyane_core::target::{Endpoint, HarnessKind, Sandbox};
use vyane_core::traits::{Harness, HarnessJob, HarnessOutcome};

#[cfg(target_os = "linux")]
use crate::readonly_view::find_hardlink_escapes;
use crate::readonly_view::{VIEW_DBUS_SOCKET_KEY, VIEW_HIDE_PATHS_KEY};
#[cfg(target_os = "linux")]
use crate::spawn::{
    RunControl, RunResult, Termination, env_key_list, materialize_env, parent_env_snapshot,
    run_capture_with_stdin,
};

/// Documented `agy` CLI binary name, resolved on `PATH` at launch time.
const BIN: &str = "agy";

/// Stable [`HarnessKind::Other`] token for this adapter.
const KIND: &str = "agy";

/// Allowed `--effort` values accepted by `agy`.
pub const AGY_EFFORTS: &[&str] = &["low", "medium", "high"];

/// Environment variable overriding `agy`'s writable state directory inside the
/// read-only view.
pub const AGY_STATE_DIR_ENV: &str = "VYANE_AGY_STATE_DIR";

const IDENTITY_KEYS: &[&str] = &[
    "owner_user_id",
    "bound_owner",
    "run_id",
    "owner-user-id",
    "bound-owner",
    "run-id",
];

const MISSING_RESULT_ERROR: &str = "agy stream ended without a result event";

/// Parsed result extracted from an `agy --output-format stream-json` stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgyParsedOutput {
    pub text: String,
    pub session_id: String,
    pub error: String,
    pub usage: Option<Usage>,
}

/// Optional metadata recovered from `agy` `init` and `result` NDJSON events.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AgyResultMetadata {
    pub model: Option<String>,
    pub duration_ms: Option<u64>,
}

/// Validated launch parameters computed before building the read-only view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgyPreparedLaunch {
    pub vendor_argv: Vec<String>,
    pub stdin_payload: String,
    pub workdir: PathBuf,
    pub dbus_socket: Option<String>,
    pub hide_paths: Vec<PathBuf>,
}

/// Read-only [`Harness`] adapter for one `agy` `stream-json` turn.
#[derive(Debug, Clone)]
pub struct AgyHarness {
    bin: String,
    allowed_models: Option<BTreeSet<String>>,
    state_dir: Option<PathBuf>,
    parent_env: Option<Vec<(String, String)>>,
}

impl AgyHarness {
    /// Construct an adapter using the default `"agy"` binary name.
    #[must_use]
    pub fn new() -> Self {
        Self {
            bin: BIN.to_owned(),
            allowed_models: None,
            state_dir: None,
            parent_env: None,
        }
    }

    /// Construct an adapter targeting an explicit `agy` binary path or name.
    #[must_use]
    pub fn with_binary(bin: impl Into<String>) -> Self {
        Self {
            bin: bin.into(),
            allowed_models: None,
            state_dir: None,
            parent_env: None,
        }
    }

    /// Restrict execution to an exact caller-configured set of model IDs.
    #[must_use]
    pub fn with_allowed_models<I, S>(mut self, models: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.allowed_models = Some(models.into_iter().map(Into::into).collect());
        self
    }

    /// Override `agy`'s writable state directory inside the read-only view.
    #[must_use]
    pub fn with_state_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.state_dir = Some(dir.into());
        self
    }

    #[doc(hidden)]
    #[must_use]
    pub fn with_binary_and_parent_env_for_tests(
        bin: impl Into<String>,
        parent_env: Vec<(String, String)>,
    ) -> Self {
        Self {
            bin: bin.into(),
            allowed_models: None,
            state_dir: None,
            parent_env: Some(parent_env),
        }
    }

    /// Validate all job inputs and construct the bare vendor argv plus NDJSON
    /// stdin payload without spawning any process.
    pub fn prepare_launch(&self, job: &HarnessJob) -> Result<AgyPreparedLaunch> {
        prepare_launch_inner(&self.bin, self.allowed_models.as_ref(), job)
    }

    /// Build the bubblewrap-wrapped command argv using `search_path` to locate
    /// `bwrap`. Fails closed if `bwrap` is missing or any view path check fails.
    pub fn build_readonly_view_argv(
        &self,
        job: &HarnessJob,
        search_path: Option<&OsStr>,
    ) -> Result<(Vec<String>, AgyPreparedLaunch, PathBuf)> {
        let prepared = self.prepare_launch(job)?;
        let state_dir = self.resolved_state_dir()?;
        let prefix = crate::readonly_view::readonly_view_prefix_with_search_path(
            &prepared.workdir,
            std::slice::from_ref(&state_dir),
            &prepared.hide_paths,
            search_path,
        )
        .map_err(|err| VyaneError::new(ErrorKind::Unsupported, err.to_string()))?;
        let mut argv = prefix;
        argv.extend(prepared.vendor_argv.iter().cloned());
        Ok((argv, prepared, state_dir))
    }

    fn resolved_state_dir(&self) -> Result<PathBuf> {
        let env_override = self
            .parent_env
            .as_ref()
            .and_then(|pairs| {
                pairs
                    .iter()
                    .find(|(k, _)| k == AGY_STATE_DIR_ENV)
                    .map(|(_, v)| v.clone())
            })
            .or_else(|| std::env::var(AGY_STATE_DIR_ENV).ok());
        agy_state_dir_with_env(self.state_dir.as_deref(), env_override.as_deref())
    }

    #[cfg(target_os = "linux")]
    fn classify_result(&self, result: RunResult) -> Result<HarnessOutcome> {
        match result.termination {
            Termination::Cancelled => Err(VyaneError::cancelled()),
            Termination::TimedOut => {
                Err(VyaneError::new(ErrorKind::Timeout, "agy harness timed out"))
            }
            Termination::Exited(code) => {
                classify_exit(code, &result.stdout, &result.stderr, result.duration)
            }
        }
    }
}

impl Default for AgyHarness {
    fn default() -> Self {
        Self::new()
    }
}

/// Resolve `agy`'s writable state directory (`override_dir`, else
/// `VYANE_AGY_STATE_DIR`, else `<home>/.gemini/antigravity-cli`).
pub fn agy_state_dir(override_dir: Option<&Path>) -> Result<PathBuf> {
    let env_val = std::env::var(AGY_STATE_DIR_ENV).ok();
    agy_state_dir_with_env(override_dir, env_val.as_deref())
}

fn agy_state_dir_with_env(
    override_dir: Option<&Path>,
    env_override: Option<&str>,
) -> Result<PathBuf> {
    if let Some(dir) = override_dir {
        if dir.as_os_str().is_empty() {
            return Err(VyaneError::new(
                ErrorKind::Config,
                "agy state_dir override must not be empty",
            ));
        }
        return Ok(dir.to_path_buf());
    }
    if let Some(raw) = env_override {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Ok(PathBuf::from(trimmed));
        }
    }
    let home = dirs::home_dir().ok_or_else(|| {
        VyaneError::new(
            ErrorKind::Config,
            "cannot resolve home directory for agy state directory",
        )
    })?;
    Ok(home.join(".gemini").join("antigravity-cli"))
}

/// Build the single NDJSON user message written to `agy`'s stdin.
#[must_use]
pub fn build_agy_stdin_payload(prompt: &str) -> String {
    let mut line = json!({
        "event": "user",
        "message": { "content": prompt }
    })
    .to_string();
    line.push('\n');
    line
}

/// Parse `agy --output-format stream-json` NDJSON lines into answer text,
/// conversation ID, error message, and normalized token usage.
#[must_use]
pub fn parse_agy_output(lines: &[String]) -> AgyParsedOutput {
    let Some(result) = last_result_object(lines) else {
        return AgyParsedOutput {
            text: lines.join("\n"),
            session_id: String::new(),
            error: MISSING_RESULT_ERROR.to_owned(),
            usage: None,
        };
    };

    let text = result
        .get("response")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let session_id = result
        .get("conversation_id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();

    let status = result.get("status");
    let error = if status.and_then(Value::as_str) == Some("SUCCESS") {
        String::new()
    } else if let Some(detail) = result
        .get("error")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        detail.to_owned()
    } else {
        format!("agy result status={}", format_status_value(status))
    };

    let usage = result
        .get("usage")
        .and_then(Value::as_object)
        .and_then(parse_usage_object);

    AgyParsedOutput {
        text,
        session_id,
        error,
        usage,
    }
}

/// Extract observed `init.model` and `result.duration_seconds` (in ms) from
/// `agy` NDJSON lines.
#[must_use]
pub fn parse_agy_metadata(lines: &[String]) -> AgyResultMetadata {
    let mut model = None;
    for event in parsed_events(lines) {
        if event.get("event").and_then(Value::as_str) != Some("init") {
            continue;
        }
        if let Some(init_model) = event
            .get("init")
            .and_then(Value::as_object)
            .and_then(|init| init.get("model"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            model = Some(init_model.to_owned());
        }
    }

    let duration_ms = last_result_object(lines)
        .and_then(|res| res.get("duration_seconds").and_then(Value::as_f64))
        .filter(|secs| secs.is_finite() && *secs > 0.0)
        .map(|secs| (secs * 1000.0) as u64);

    AgyResultMetadata { model, duration_ms }
}

fn parsed_events(lines: &[String]) -> Vec<Map<String, Value>> {
    let mut events = Vec::new();
    for line in lines {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(Value::Object(map)) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if map.get("event").and_then(Value::as_str).is_some() {
            events.push(map);
        }
    }
    events
}

fn last_result_object(lines: &[String]) -> Option<Map<String, Value>> {
    let mut found = None;
    for mut event in parsed_events(lines) {
        if event.get("event").and_then(Value::as_str) == Some("result")
            && let Some(Value::Object(result_obj)) = event.remove("result")
        {
            found = Some(result_obj);
        }
    }
    found
}

fn format_status_value(status: Option<&Value>) -> String {
    match status {
        Some(Value::String(s)) => format!("'{s}'"),
        Some(Value::Null) | None => "None".to_owned(),
        Some(other) => other.to_string(),
    }
}

fn parse_nonneg_u64(value: Option<&Value>) -> u64 {
    match value {
        Some(Value::Number(num)) => {
            if let Some(u) = num.as_u64() {
                u
            } else if let Some(i) = num.as_i64() {
                u64::try_from(i).unwrap_or(0)
            } else if let Some(f) = num.as_f64()
                && f.is_finite()
                && f > 0.0
            {
                f as u64
            } else {
                0
            }
        }
        Some(Value::String(s)) => s.trim().parse::<u64>().unwrap_or(0),
        _ => 0,
    }
}

fn parse_optional_nonneg_u64(value: Option<&Value>) -> Option<u64> {
    let raw = value?;
    if raw.is_null() {
        return None;
    }
    let parsed = parse_nonneg_u64(Some(raw));
    Some(parsed)
}

fn parse_usage_object(usage: &Map<String, Value>) -> Option<Usage> {
    let input_tokens = parse_nonneg_u64(usage.get("input_tokens"));
    let output_tokens = parse_nonneg_u64(usage.get("output_tokens"));
    let thinking_opt = parse_optional_nonneg_u64(usage.get("thinking_tokens"));
    let cache_read_opt = parse_optional_nonneg_u64(usage.get("cache_read_tokens"));
    let total_raw = parse_nonneg_u64(usage.get("total_tokens"));
    let total_tokens = if total_raw > 0 {
        total_raw
    } else {
        input_tokens.saturating_add(output_tokens)
    };
    let thinking = thinking_opt.unwrap_or(0);
    let cache_read = cache_read_opt.unwrap_or(0);
    if input_tokens == 0
        && output_tokens == 0
        && total_tokens == 0
        && thinking == 0
        && cache_read == 0
    {
        return None;
    }
    Some(Usage {
        input_tokens,
        output_tokens,
        reasoning_tokens: thinking_opt.filter(|&v| v > 0),
        cached_input_tokens: cache_read_opt.filter(|&v| v > 0),
    })
}

fn prepare_launch_inner(
    bin: &str,
    allowed_models: Option<&BTreeSet<String>>,
    job: &HarnessJob,
) -> Result<AgyPreparedLaunch> {
    if job.sandbox != Sandbox::ReadOnly {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "agy harness supports Sandbox::ReadOnly only; write and full tiers are refused before spawn",
        ));
    }

    if let Some(endpoint) = &job.endpoint {
        reject_non_empty_endpoint(endpoint)?;
    }

    if job.harness_lifecycle_reporter.is_some() {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "agy harness uses stdin for prompt delivery and cannot share a lifecycle start gate",
        ));
    }

    let workdir = job
        .workdir
        .as_ref()
        .filter(|dir| !dir.as_os_str().is_empty())
        .ok_or_else(|| {
            VyaneError::new(
                ErrorKind::Config,
                "agy harness requires an explicit non-empty workdir for the read-only view",
            )
        })?
        .clone();

    let mut extra = job.params.extra.clone();

    // 1. Model: job.model if non-empty, else params.extra["model"].
    let extra_model = pop_optional_string(&mut extra, "model")?;
    let model = if !job.model.as_str().is_empty() {
        job.model.as_str().to_owned()
    } else {
        extra_model.unwrap_or_default()
    };
    validate_model(&model, allowed_models)?;

    // 2. Effort: params.extra["effort"] or params.extra["reasoning_effort"] or job.params.effort.
    let effort_extra = pop_optional_string(&mut extra, "effort")?;
    let reasoning_extra = pop_optional_string(&mut extra, "reasoning_effort")?;
    let effort = effort_extra
        .filter(|s| !s.is_empty())
        .or_else(|| reasoning_extra.filter(|s| !s.is_empty()))
        .or_else(|| job.params.effort.map(|e| e.as_str().to_owned()));
    if let Some(ref eff) = effort
        && !AGY_EFFORTS.contains(&eff.as_str())
    {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            format!("agy effort must be one of {AGY_EFFORTS:?}, got {eff:?}"),
        ));
    }

    // 3. View options, provider, and identity keys.
    let dbus_socket =
        pop_optional_string(&mut extra, VIEW_DBUS_SOCKET_KEY)?.filter(|s| !s.trim().is_empty());
    let hide_paths = pop_hide_paths(&mut extra)?;
    extra.remove("provider");
    for key in IDENTITY_KEYS {
        extra.remove(*key);
    }

    // 4. Strict allowlist: refuse any unknown remaining extra_args key.
    if !extra.is_empty() {
        let mut keys: Vec<&str> = extra.keys().map(String::as_str).collect();
        keys.sort_unstable();
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            format!("unsupported agy params.extra keys: {keys:?}"),
        ));
    }

    // 5. Optional resume conversation handle.
    let resume = job
        .resume
        .as_deref()
        .filter(|id| !id.is_empty())
        .map(validate_conversation_handle)
        .transpose()?;

    let mut vendor_argv = vec![
        bin.to_owned(),
        "-p=".to_owned(),
        "--input-format".to_owned(),
        "stream-json".to_owned(),
        "--output-format".to_owned(),
        "stream-json".to_owned(),
        "--disable-slash-commands".to_owned(),
        "--model".to_owned(),
        model,
    ];
    if let Some(eff) = effort {
        vendor_argv.push("--effort".to_owned());
        vendor_argv.push(eff);
    }
    if let Some(conv) = resume {
        vendor_argv.push("--conversation".to_owned());
        vendor_argv.push(conv);
    }
    vendor_argv.push("--add-dir".to_owned());
    vendor_argv.push(workdir.to_string_lossy().into_owned());

    let stdin_payload = build_agy_stdin_payload(&job.prompt);

    Ok(AgyPreparedLaunch {
        vendor_argv,
        stdin_payload,
        workdir,
        dbus_socket,
        hide_paths,
    })
}

fn reject_non_empty_endpoint(endpoint: &Endpoint) -> Result<()> {
    if !endpoint.base_url.trim().is_empty() || endpoint.auth.is_some() {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "agy harness does not support custom endpoint base_url or credential injection",
        ));
    }
    Ok(())
}

fn pop_optional_string(extra: &mut Map<String, Value>, key: &str) -> Result<Option<String>> {
    let Some(val) = extra.remove(key) else {
        return Ok(None);
    };
    match val {
        Value::Null => Ok(None),
        Value::String(s) => Ok(Some(s)),
        _ => Err(VyaneError::new(
            ErrorKind::Config,
            format!("agy params.extra[{key:?}] must be a string"),
        )),
    }
}

fn pop_hide_paths(extra: &mut Map<String, Value>) -> Result<Vec<PathBuf>> {
    let Some(val) = extra.remove(VIEW_HIDE_PATHS_KEY) else {
        return Ok(Vec::new());
    };
    match val {
        Value::Null => Ok(Vec::new()),
        Value::String(s) => {
            if s.trim().is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![PathBuf::from(s)])
            }
        }
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    Value::String(s) => {
                        if !s.trim().is_empty() {
                            out.push(PathBuf::from(s));
                        }
                    }
                    _ => {
                        return Err(VyaneError::new(
                            ErrorKind::Config,
                            format!(
                                "agy params.extra[{VIEW_HIDE_PATHS_KEY:?}] entries must be strings"
                            ),
                        ));
                    }
                }
            }
            Ok(out)
        }
        _ => Err(VyaneError::new(
            ErrorKind::Config,
            format!(
                "agy params.extra[{VIEW_HIDE_PATHS_KEY:?}] must be a string or array of strings"
            ),
        )),
    }
}

fn validate_model(model: &str, allowed_models: Option<&BTreeSet<String>>) -> Result<()> {
    if model.is_empty() {
        return Err(VyaneError::new(
            ErrorKind::Config,
            "agy harness requires an explicit non-empty model id",
        ));
    }
    if model != model.trim() {
        return Err(VyaneError::new(
            ErrorKind::Config,
            "agy model id must not have leading or trailing whitespace",
        ));
    }
    if model.contains('/') {
        return Err(VyaneError::new(
            ErrorKind::Config,
            "agy model id must be a bare id without '/' routing prefixes",
        ));
    }
    if model.starts_with('-') {
        return Err(VyaneError::new(
            ErrorKind::Config,
            "agy model id must not start with '-'",
        ));
    }
    if model.chars().any(char::is_control) {
        return Err(VyaneError::new(
            ErrorKind::Config,
            "agy model id must not contain control characters",
        ));
    }
    if let Some(allowed) = allowed_models
        && !allowed.contains(model)
    {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            format!("agy model {model:?} is not in the configured allowed_models list"),
        ));
    }
    Ok(())
}

fn validate_conversation_handle(id: &str) -> Result<String> {
    if id.trim().is_empty()
        || id != id.trim()
        || id.starts_with('-')
        || id.chars().any(char::is_control)
    {
        return Err(VyaneError::new(
            ErrorKind::Config,
            "agy conversation handle must be non-empty without leading '-' or control characters",
        ));
    }
    Ok(id.to_owned())
}

#[cfg(any(target_os = "linux", test))]
fn classify_exit(
    code: i32,
    stdout: &str,
    stderr: &str,
    duration: Duration,
) -> Result<HarnessOutcome> {
    let mut lines: Vec<String> = stdout.lines().map(ToOwned::to_owned).collect();
    lines.extend(stderr.lines().map(ToOwned::to_owned));
    let parsed = parse_agy_output(&lines);

    if code != 0 {
        let detail = if !parsed.error.is_empty() {
            parsed.error
        } else if !parsed.text.is_empty() {
            parsed.text
        } else {
            format!("agy exited with code {code}")
        };
        return Err(VyaneError::new(
            ErrorKind::HarnessFailed,
            format!("agy exited with code {code}: {detail}"),
        ));
    }
    if !parsed.error.is_empty() {
        return Err(VyaneError::new(ErrorKind::HarnessFailed, parsed.error));
    }
    Ok(HarnessOutcome {
        text: parsed.text,
        native_session_id: (!parsed.session_id.is_empty()).then_some(parsed.session_id),
        usage: parsed.usage,
        exit_code: code,
        duration,
    })
}

#[async_trait]
impl Harness for AgyHarness {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Other(KIND.to_owned())
    }

    async fn available(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            crate::probe::binary_available(&self.bin).await
                && crate::probe::binary_available("bwrap").await
        }
        #[cfg(not(target_os = "linux"))]
        {
            false
        }
    }

    async fn run(&self, job: HarnessJob, cancel: CancellationToken) -> Result<HarnessOutcome> {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = cancel;
            // Validate job options first so bad sandbox/model/effort/extra_args
            // fail with their specific reason even on non-Linux hosts.
            let _prepared = self.prepare_launch(&job)?;
            Err(VyaneError::new(
                ErrorKind::Unsupported,
                "agy read-only view requires Linux bubblewrap (bwrap); unconfined bare agy is never started",
            ))
        }

        #[cfg(target_os = "linux")]
        {
            let parent = self.parent_env.clone().unwrap_or_else(parent_env_snapshot);
            let search_path_str = parent
                .iter()
                .find(|(k, _)| k == "PATH")
                .map(|(_, v)| v.clone());
            let search_path = search_path_str.as_deref().map(OsStr::new);

            let (wrapped_argv, prepared, state_dir) =
                self.build_readonly_view_argv(&job, search_path)?;

            let mut iter = wrapped_argv.into_iter();
            let program = iter.next().ok_or_else(|| {
                VyaneError::new(
                    ErrorKind::Unsupported,
                    "readonly view prefix produced an empty argv",
                )
            })?;
            let args: Vec<String> = iter.collect();

            let env = materialize_env(&job.env, parent);
            tracing::debug!(
                harness = KIND,
                env_keys = %env_key_list(&env),
                "spawning agy inside read-only view"
            );

            let run_result = run_capture_with_stdin(
                &program,
                &args,
                Some(&prepared.workdir),
                &env,
                RunControl::new(cancel, job.timeout, None),
                prepared.stdin_payload.as_bytes(),
            )
            .await;

            // Post-run hardlink escape scan on the writable state dir; warns
            // without masking the subprocess outcome.
            match find_hardlink_escapes(&[state_dir.as_path()], None) {
                Ok(escapes) if !escapes.is_empty() => {
                    tracing::warn!(
                        harness = KIND,
                        count = escapes.len(),
                        "readonly_view.hardlink_escape_runtime detected after agy run"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        harness = KIND,
                        error = %err,
                        "post-run hardlink scan failed after agy run"
                    );
                }
                Ok(_) => {}
            }

            let finished = run_result?;
            self.classify_result(finished)
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn s(lines: &[&str]) -> Vec<String> {
        lines.iter().map(|line| (*line).to_owned()).collect()
    }

    #[test]
    fn stdin_payload_encodes_user_event_ndjson() {
        let payload = build_agy_stdin_payload("hello \"world\"\nline 2");
        assert!(payload.ends_with('\n'));
        let val: Value = serde_json::from_str(payload.trim_end()).unwrap();
        assert_eq!(val["event"], "user");
        assert_eq!(val["message"]["content"], "hello \"world\"\nline 2");
    }

    #[test]
    fn parse_output_ignores_noise_uses_last_result_and_maps_usage() {
        let lines = s(&[
            "WARN: noisy stderr line",
            r#"{"not_an_event": true}"#,
            r#"{"event": "init", "init": {"model": "example-model-v1"}}"#,
            r#"{"event": "step_update", "delta": "part 1"}"#,
            r#"{"event": "result", "result": {"status": "ERROR", "error": "stale"}}"#,
            r#"{"event": "result", "result": {"status": "SUCCESS", "response": "final answer", "conversation_id": "conv-42", "duration_seconds": 1.75, "usage": {"input_tokens": 120, "output_tokens": 45, "thinking_tokens": 30, "cache_read_tokens": 80, "total_tokens": 195}}}"#,
        ]);

        let parsed = parse_agy_output(&lines);
        assert_eq!(parsed.text, "final answer");
        assert_eq!(parsed.session_id, "conv-42");
        assert!(parsed.error.is_empty());
        assert_eq!(
            parsed.usage,
            Some(Usage {
                input_tokens: 120,
                output_tokens: 45,
                reasoning_tokens: Some(30),
                cached_input_tokens: Some(80),
            })
        );

        let meta = parse_agy_metadata(&lines);
        assert_eq!(meta.model.as_deref(), Some("example-model-v1"));
        assert_eq!(meta.duration_ms, Some(1750));
    }

    #[test]
    fn parse_output_handles_missing_result_non_success_and_zero_usage() {
        let missing = parse_agy_output(&s(&[
            "plain log",
            r#"{"event": "step_update", "delta": "partial"}"#,
        ]));
        assert_eq!(missing.error, MISSING_RESULT_ERROR);
        assert!(missing.usage.is_none());

        let failed = parse_agy_output(&s(&[
            r#"{"event": "result", "result": {"status": "ERROR", "error": "quota exceeded", "usage": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}}}"#,
        ]));
        assert_eq!(failed.error, "quota exceeded");
        assert!(failed.usage.is_none());

        let unnamed_fail = parse_agy_output(&s(&[
            r#"{"event": "result", "result": {"status": "CANCELLED"}}"#,
        ]));
        assert_eq!(unnamed_fail.error, "agy result status='CANCELLED'");
    }

    #[test]
    fn classify_exit_maps_success_and_failures() {
        let ok_stdout = r#"{"event":"result","result":{"status":"SUCCESS","response":"ok","conversation_id":"c1","usage":{"input_tokens":5,"output_tokens":3}}}"#;
        let outcome = classify_exit(0, ok_stdout, "", Duration::from_millis(50)).unwrap();
        assert_eq!(outcome.text, "ok");
        assert_eq!(outcome.native_session_id.as_deref(), Some("c1"));
        assert_eq!(outcome.exit_code, 0);

        let err_zero = classify_exit(0, "no json here", "", Duration::from_millis(10)).unwrap_err();
        assert_eq!(err_zero.kind, ErrorKind::HarnessFailed);
        assert!(err_zero.message.contains(MISSING_RESULT_ERROR));

        let err_nonzero = classify_exit(2, "", "boom", Duration::from_millis(10)).unwrap_err();
        assert_eq!(err_nonzero.kind, ErrorKind::HarnessFailed);
        assert!(err_nonzero.message.contains("code 2"));
    }
}
