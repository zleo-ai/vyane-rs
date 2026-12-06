//! [`Harness`] for the **Codex CLI**, invoked non-interactively via `exec`.
//!
//! Command shape (verified against `codex --help`, `codex exec --help`, and
//! `codex exec resume --help`, CLI 0.142.x):
//!
//! ```text
//! codex --ask-for-approval never [--model M] --sandbox <mode> [-c ...]
//!       [-c model_reasoning_effort="E"]
//!       exec --json -o <last-message-file> --skip-git-repo-check
//!       --ignore-user-config -C <workdir> -- <prompt>
//! ```
//!
//! Resume shape:
//!
//! ```text
//! codex --ask-for-approval never [--model M] --sandbox <mode> [-c ...]
//!       exec resume --json -o <last-message-file> --skip-git-repo-check
//!       --ignore-user-config <session-id> -- <prompt>
//! ```
//!
//! * `--json` emits JSONL events (parsed for session id + usage); `-o/--output-
//!   last-message` writes the final answer to a file we read (authoritative
//!   answer text, not the event stream).
//! * `--sandbox` mapping: see [`sandbox_value`]
//!   (`read-only`/`workspace-write`/`danger-full-access`).
//! * `--sandbox` is placed before `exec`: `codex exec resume` does not accept
//!   the flag, while the top-level `codex --sandbox ... exec resume ...` form
//!   is accepted and preserves the sandbox contract on resumed runs.
//! * Resumed runs omit both `-C <workdir>` and process cwd override: Codex
//!   reuses the cwd recorded in the native session, and applying a second cwd
//!   at process spawn would make argv and runtime behavior disagree.
//! * `--ask-for-approval never` keeps non-interactive runs headless without
//!   granting more filesystem access than the selected sandbox.
//! * The prompt is one positional argument after `--`. When the working
//!   directory has project instructions, that argument is a bounded
//!   `AGENTS.md` preamble followed by the task text. Codex also reads
//!   `AGENTS.md` up to the git root, so the instructions can appear twice,
//!   and each resume turn includes the preamble again. On Windows an
//!   unwrappable batch shim refuses the preamble because it contains
//!   newlines.
//! * Custom endpoint: defined **inline** via `-c model_providers.<name>.*`
//!   config overrides (base URL / wire API / key-env name) plus
//!   `-c model_provider=<name>` to select it — never by writing the user's
//!   global `~/.codex/config.toml`. The API key value is injected into the
//!   child env under the name Codex is told to read (`env_key`). We add
//!   `--ignore-user-config` so the run is fully self-contained.

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;
use vyane_core::error::{ErrorKind, Result, VyaneError};
use vyane_core::target::{Endpoint, HarnessKind, Protocol, Sandbox, Secret};
use vyane_core::traits::{
    Harness, HarnessExecutionContext, HarnessJob, HarnessOutcome, HarnessStreamEvent,
};
use vyane_core::{HarnessSpawnAuthority, PinnedWorkdir};

use crate::agent_stream::{ToolNameIndex, tool_result_event_named};
use crate::parse::{combine_codex, parse_codex_events};
use crate::spawn::{
    PINNED_WORKDIR_CHILD_PATH, RunControl, RunResult, Termination, env_key_list, materialize_env,
    parent_env_snapshot, run_capture_with_pinned, run_stream_capture_with_pinned,
};

/// The Codex binary name (resolved via `PATH` at spawn time).
const BIN: &str = "codex";

/// Config key/provider name we define inline for a custom endpoint. A safe
/// identifier (no dots) so the `-c model_providers.<name>.*` dotted path parses.
const PROVIDER_NAME: &str = "vyane";

/// Env var Codex reads for the OpenAI-compatible API key. We tell Codex to read
/// the key from this name (`env_key`) and inject the value under it.
const ENV_API_KEY: &str = "OPENAI_API_KEY";

/// `Harness` adapter for the Codex CLI.
#[derive(Debug, Clone)]
pub struct CodexCliHarness {
    bin: String,
}

impl CodexCliHarness {
    pub fn new() -> Self {
        Self { bin: BIN.into() }
    }

    /// Construct a harness with an explicit binary path/name.
    ///
    /// This is primarily useful for tests with fake CLI scripts; production
    /// callers normally use [`Self::new`] and resolve `codex` through `PATH`.
    pub fn with_binary(bin: impl Into<String>) -> Self {
        Self { bin: bin.into() }
    }
}

impl Default for CodexCliHarness {
    fn default() -> Self {
        Self::new()
    }
}

/// Map a [`Sandbox`] level onto the Codex `--sandbox` value.
///
/// Verified against `codex exec --help`: possible values are `read-only`,
/// `workspace-write`, `danger-full-access`. Vyane's `ReadOnly`/`Write`/`Full`
/// map straight onto them; the mapping never grants more than asked.
pub(crate) fn sandbox_value(sandbox: Sandbox) -> &'static str {
    match sandbox {
        Sandbox::ReadOnly => "read-only",
        Sandbox::Write => "workspace-write",
        Sandbox::Full => "danger-full-access",
    }
}

/// Map a [`Protocol`] to the Codex `wire_api` value for a custom provider.
/// Codex speaks either the OpenAI Chat Completions API (`chat`) or the OpenAI
/// Responses API (`responses`).
fn wire_api_for(protocol: Protocol) -> Result<&'static str> {
    match protocol {
        Protocol::OpenaiChat => Ok("chat"),
        Protocol::OpenaiResponses => Ok("responses"),
        Protocol::AnthropicMessages => Err(VyaneError::new(
            ErrorKind::Unsupported,
            "transport/protocol/harness combo unsupported: cli_wrap / anthropic_messages / codex-cli",
        )),
        _ => Err(VyaneError::new(
            ErrorKind::Unsupported,
            format!("unsupported codex-cli wire protocol {protocol}"),
        )),
    }
}

/// Emit the `-c` config-override tokens that define the custom provider inline
/// and select it. Only emitted when `endpoint` carries a base URL; otherwise
/// the harness authenticates natively and we add nothing.
///
/// `protocol` decides the `wire_api`. TOML values are JSON-quoted so a value
/// containing a quote can't break the `-c` token.
pub(crate) fn provider_config_args(
    endpoint: Option<&Endpoint>,
    protocol: Protocol,
) -> Result<Vec<String>> {
    let mut out = Vec::new();
    let wire = wire_api_for(protocol)?;

    let Some(ep) = endpoint else {
        return Ok(out);
    };
    if ep.base_url.is_empty() {
        return Ok(out);
    }

    let mut kv = |key: &str, value: &str| {
        out.push("-c".to_string());
        // serde_json::to_string on a &str yields a valid TOML basic string.
        let quoted = serde_json::to_string(value).unwrap_or_else(|_| format!("\"{value}\""));
        out.push(format!("{key}={quoted}"));
    };

    kv(
        &format!("model_providers.{PROVIDER_NAME}.name"),
        PROVIDER_NAME,
    );
    kv(
        &format!("model_providers.{PROVIDER_NAME}.base_url"),
        &ep.base_url,
    );
    kv(&format!("model_providers.{PROVIDER_NAME}.wire_api"), wire);
    // Tell Codex which env var holds the API key (we inject its value below).
    if ep.auth.is_some() {
        kv(
            &format!("model_providers.{PROVIDER_NAME}.env_key"),
            ENV_API_KEY,
        );
    }
    // Select the provider we just defined.
    kv("model_provider", PROVIDER_NAME);

    Ok(out)
}

/// Construct the full Codex argv (excluding the program name) for a job.
///
/// `last_message_path` is where the CLI writes the final answer (`-o`); the
/// harness reads it back. `protocol` drives the custom-provider `wire_api`.
///
/// Pure function so an argv-echo fake CLI can assert it exactly.
#[cfg(test)]
pub(crate) fn build_argv(
    job: &HarnessJob,
    last_message_path: &str,
    protocol: Protocol,
) -> Result<Vec<String>> {
    build_argv_scoped(job, last_message_path, protocol, None)
}

fn build_argv_scoped(
    job: &HarnessJob,
    last_message_path: &str,
    protocol: Protocol,
    pinned_workdir: Option<&PinnedWorkdir>,
) -> Result<Vec<String>> {
    let mut args: Vec<String> = Vec::new();

    let resuming = job.resume.as_ref().map(|s| !s.is_empty()).unwrap_or(false);

    // Global options accepted before `exec`. Keeping model/sandbox/config here
    // makes fresh and resumed runs use one shape; in particular
    // `codex exec resume` rejects `--sandbox`, but top-level `codex --sandbox
    // ... exec resume ...` accepts it.
    args.push("--ask-for-approval".into());
    args.push("never".into());

    if !job.model.as_str().is_empty() {
        args.push("--model".into());
        args.push(job.model.as_str().to_string());
    }

    // Codex reads reasoning effort from a TOML config override. `Effort` is a
    // closed enum whose string forms contain no quoting characters, so this is
    // both a valid TOML string and the exact two-token `-c <key=value>` shape.
    if let Some(effort) = job.params.effort {
        args.push("-c".into());
        args.push(format!("model_reasoning_effort=\"{}\"", effort.as_str()));
    }

    args.push("--sandbox".into());
    args.push(sandbox_value(job.sandbox).into());

    args.extend(provider_config_args(job.endpoint.as_ref(), protocol)?);

    args.push("exec".into());
    if resuming {
        args.push("resume".into());
    }

    // Machine-readable events + final-answer file.
    args.push("--json".into());
    args.push("-o".into());
    args.push(last_message_path.to_string());

    // Run outside a git repo without complaint; self-contained config.
    args.push("--skip-git-repo-check".into());
    args.push("--ignore-user-config".into());

    // Working root. On a fresh run pass `-C <workdir>`; on resume Codex reuses
    // the recorded session cwd, so `-C` is omitted to avoid conflicting with it.
    if !resuming {
        let workdir = if pinned_workdir.is_some() {
            Some(std::path::PathBuf::from(PINNED_WORKDIR_CHILD_PATH))
        } else {
            job.workdir.clone()
        };
        if let Some(dir) = workdir {
            args.push("-C".into());
            args.push(dir.display().to_string());
        }
    }

    if resuming {
        // Safe: resuming implies Some(non-empty).
        if let Some(id) = &job.resume {
            args.push(id.clone());
        }
    }

    // `--` guards a prompt that begins with `-` from being parsed as a flag.
    // The preamble stays in the same positional: `codex exec` rejects a
    // second prompt argument.
    args.push("--".into());
    args.push(crate::agents_md::compose_prompt_with_agents_md(
        &job.prompt,
        job.workdir.as_deref(),
    ));

    Ok(args)
}

/// Env-var injections for Codex from `job.endpoint`: only the API key value,
/// under the name Codex is told to read (`env_key`). Base URL / wire API go via
/// `-c` config args, not env. `None` endpoint ⇒ nothing (native auth).
pub(crate) fn endpoint_injections(endpoint: Option<&Endpoint>) -> Vec<(String, Secret)> {
    let mut out = Vec::new();
    if let Some(ep) = endpoint
        && let Some(auth) = &ep.auth
    {
        out.push((ENV_API_KEY.into(), auth.secret.clone()));
    }
    out
}

fn json_summary(value: Option<&serde_json::Value>) -> String {
    value
        .map(|value| {
            value
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| value.to_string())
        })
        .unwrap_or_default()
}

fn tool_event(name: &str, summary: Option<&serde_json::Value>) -> HarnessStreamEvent {
    HarnessStreamEvent::ToolUse {
        name: name.to_string(),
        summary: json_summary(summary),
    }
}

fn finish_tool(
    start: HarnessStreamEvent,
    item: &serde_json::Value,
    name: &str,
    names: &ToolNameIndex,
) -> Vec<HarnessStreamEvent> {
    let mut events = vec![start];
    if let Some(result) = tool_result_event_named(item, Some(name), names) {
        events.push(result);
    }
    events
}

fn codex_item_events(
    item: &serde_json::Value,
    names: &mut ToolNameIndex,
) -> Vec<HarnessStreamEvent> {
    match item.get("type").and_then(serde_json::Value::as_str) {
        Some("agent_message") => item
            .get("text")
            .and_then(serde_json::Value::as_str)
            .filter(|text| !text.is_empty())
            .map(|text| vec![HarnessStreamEvent::Delta(text.to_string())])
            .unwrap_or_default(),
        Some("reasoning") | Some("thinking") => crate::agent_stream::reasoning_delta(item)
            .into_iter()
            .collect(),
        Some("tool_result") | Some("function_call_output") | Some("custom_tool_call_output") => {
            tool_result_events(item, names)
        }
        Some("command_execution") => finish_tool(
            tool_event("command_execution", item.get("command")),
            item,
            "command_execution",
            names,
        ),
        Some("file_change") => finish_tool(
            tool_event("file_change", item.get("changes")),
            item,
            "file_change",
            names,
        ),
        Some("mcp_tool_call") => {
            let name = item
                .get("tool")
                .or_else(|| item.get("name"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or("mcp_tool_call");
            finish_tool(
                tool_event(name, item.get("arguments").or_else(|| item.get("input"))),
                item,
                name,
                names,
            )
        }
        Some("web_search") => finish_tool(
            tool_event("web_search", item.get("query")),
            item,
            "web_search",
            names,
        ),
        Some("function_call") | Some("tool_call") | Some("custom_tool_call") => {
            function_call_events(
                item,
                item.get("arguments").or_else(|| item.get("input")),
                names,
            )
        }
        _ => Vec::new(),
    }
}

fn response_content_part(
    part: &serde_json::Value,
    names: &ToolNameIndex,
) -> Option<HarnessStreamEvent> {
    match part.get("type").and_then(serde_json::Value::as_str) {
        Some("output_text" | "text") => part
            .get("text")
            .and_then(serde_json::Value::as_str)
            .filter(|text| !text.is_empty())
            .map(|text| HarnessStreamEvent::Delta(text.to_string())),
        Some("thinking" | "reasoning" | "reasoning_text") => {
            crate::agent_stream::reasoning_delta(part)
        }
        Some("tool_result") => tool_result_event_named(part, None, names),
        _ => None,
    }
}

fn response_item_events(
    payload: &serde_json::Value,
    names: &mut ToolNameIndex,
) -> Vec<HarnessStreamEvent> {
    match payload.get("type").and_then(serde_json::Value::as_str) {
        Some("message") => payload
            .get("content")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|part| response_content_part(part, names))
            .collect(),
        Some("reasoning") | Some("reasoning_text") | Some("thinking") => {
            crate::agent_stream::reasoning_delta(payload)
                .into_iter()
                .collect()
        }
        Some("function_call_output") | Some("tool_result") | Some("custom_tool_call_output") => {
            tool_result_events(payload, names)
        }
        Some("function_call") | Some("custom_tool_call") | Some("tool_call") => {
            function_call_events(
                payload,
                payload.get("arguments").or_else(|| payload.get("input")),
                names,
            )
        }
        Some("web_search_call") => finish_tool(
            tool_event(
                "web_search",
                payload.get("action").or_else(|| payload.get("query")),
            ),
            payload,
            "web_search",
            names,
        ),
        Some("tool_search_call") => finish_tool(
            tool_event(
                "tool_search",
                payload.get("arguments").or_else(|| payload.get("query")),
            ),
            payload,
            "tool_search",
            names,
        ),
        _ => Vec::new(),
    }
}

fn function_call_events(
    value: &serde_json::Value,
    summary: Option<&serde_json::Value>,
    names: &mut ToolNameIndex,
) -> Vec<HarnessStreamEvent> {
    remember_function_call(value, names);
    let name = function_call_name(value);
    finish_tool(tool_event(&name, summary), value, &name, names)
}

fn tool_result_events(value: &serde_json::Value, names: &ToolNameIndex) -> Vec<HarnessStreamEvent> {
    tool_result_event_named(value, None, names)
        .into_iter()
        .collect()
}

fn function_call_name(value: &serde_json::Value) -> String {
    explicit_function_name(value)
        .unwrap_or("unknown")
        .to_string()
}

fn explicit_function_name(value: &serde_json::Value) -> Option<&str> {
    value
        .get("name")
        .and_then(serde_json::Value::as_str)
        .filter(|name| !name.trim().is_empty())
}

fn remember_function_call(value: &serde_json::Value, names: &mut ToolNameIndex) {
    let Some(name) = explicit_function_name(value) else {
        return;
    };
    let Some(id) = value.get("call_id").and_then(serde_json::Value::as_str) else {
        return;
    };
    names.remember(id, name);
}

/// Convert one Codex `exec --json` line into live harness events.
///
/// Current Codex emits completed items as `{ type: "item.completed", item:
/// {...} }`. Compatibility arms cover older internal `event_msg` and
/// `response_item` envelopes without changing the authoritative final-answer
/// path (`--output-last-message`). A reasoning item becomes
/// [`HarnessStreamEvent::ReasoningDelta`]. A completed tool item keeps its
/// tool-use event and, when the same object carries a non-empty result,
/// also emits [`HarnessStreamEvent::ToolResult`]. Empty text is dropped.
///
/// `names` remembers each `function_call` `call_id` and `name`. A later
/// `function_call_output` that cites that id uses the recorded name. An id
/// that was never recorded keeps the previous resolution, so the id itself
/// is the name when the output has no tool name of its own. One streaming
/// run keeps a single index across lines.
fn parse_stream_line_with(line: &str, names: &mut ToolNameIndex) -> Vec<HarnessStreamEvent> {
    let Ok(event) = serde_json::from_str::<serde_json::Value>(line) else {
        return Vec::new();
    };

    match event.get("type").and_then(serde_json::Value::as_str) {
        Some("item.completed") => event
            .get("item")
            .map(|item| codex_item_events(item, names))
            .unwrap_or_default(),
        Some("event_msg") => {
            let Some(payload) = event.get("payload") else {
                return Vec::new();
            };
            match payload.get("type").and_then(serde_json::Value::as_str) {
                Some("agent_message") => payload
                    .get("message")
                    .or_else(|| payload.get("text"))
                    .and_then(serde_json::Value::as_str)
                    .filter(|text| !text.is_empty())
                    .map(|text| vec![HarnessStreamEvent::Delta(text.to_string())])
                    .unwrap_or_default(),
                Some("agent_reasoning") | Some("reasoning") | Some("thinking") => {
                    crate::agent_stream::reasoning_delta(payload)
                        .into_iter()
                        .collect()
                }
                Some("exec_command_begin") => {
                    vec![tool_event("exec_command", payload.get("command"))]
                }
                Some("exec_command_end") => {
                    tool_result_event_named(payload, Some("exec_command"), names)
                        .into_iter()
                        .collect()
                }
                Some("patch_apply_begin") => {
                    vec![tool_event("apply_patch", payload.get("changes"))]
                }
                Some("patch_apply_end") => {
                    tool_result_event_named(payload, Some("apply_patch"), names)
                        .into_iter()
                        .collect()
                }
                Some("function_call") | Some("tool_call") => {
                    function_call_events(payload, payload.get("arguments"), names)
                }
                Some("function_call_output")
                | Some("custom_tool_call_output")
                | Some("tool_result") => tool_result_events(payload, names),
                _ => Vec::new(),
            }
        }
        Some("response_item") => event
            .get("payload")
            .map(|payload| response_item_events(payload, names))
            .unwrap_or_default(),
        Some("function_call") | Some("tool_call") => {
            function_call_events(&event, event.get("arguments"), names)
        }
        Some("function_call_output") | Some("custom_tool_call_output") => {
            tool_result_events(&event, names)
        }
        Some("reasoning") | Some("thinking") => crate::agent_stream::reasoning_delta(&event)
            .into_iter()
            .collect(),
        Some("tool_result") => tool_result_events(&event, names),
        // Compatibility with early emitters that exposed the item directly.
        Some("item") | Some("message") => codex_item_events(&event, names),
        _ => Vec::new(),
    }
}

#[cfg(test)]
fn parse_stream_line(line: &str) -> Vec<HarnessStreamEvent> {
    let mut names = ToolNameIndex::new();
    parse_stream_line_with(line, &mut names)
}

#[async_trait]
impl Harness for CodexCliHarness {
    fn kind(&self) -> HarnessKind {
        HarnessKind::CodexCli
    }

    async fn available(&self) -> bool {
        crate::probe::binary_available(&self.bin).await
    }

    async fn run(&self, job: HarnessJob, cancel: CancellationToken) -> Result<HarnessOutcome> {
        self.run_with_context(job, None, None, cancel).await
    }

    async fn run_scoped(
        &self,
        job: HarnessJob,
        context: HarnessExecutionContext,
        cancel: CancellationToken,
    ) -> Result<HarnessOutcome> {
        self.run_with_context(
            job,
            context.pinned_workdir(),
            context.spawn_authority(),
            cancel,
        )
        .await
    }

    async fn run_stream(
        &self,
        job: HarnessJob,
        cancel: CancellationToken,
        on_event: Box<dyn FnMut(HarnessStreamEvent) + Send + Sync>,
    ) -> Result<HarnessOutcome> {
        self.run_stream_with_context(job, None, None, cancel, on_event)
            .await
    }

    async fn run_stream_scoped(
        &self,
        job: HarnessJob,
        context: HarnessExecutionContext,
        cancel: CancellationToken,
        on_event: Box<dyn FnMut(HarnessStreamEvent) + Send + Sync>,
    ) -> Result<HarnessOutcome> {
        self.run_stream_with_context(
            job,
            context.pinned_workdir(),
            context.spawn_authority(),
            cancel,
            on_event,
        )
        .await
    }
}

impl CodexCliHarness {
    async fn run_with_context(
        &self,
        job: HarnessJob,
        pinned_workdir: Option<&PinnedWorkdir>,
        spawn_authority: Option<&HarnessSpawnAuthority>,
        cancel: CancellationToken,
    ) -> Result<HarnessOutcome> {
        reject_pinned_resume(&job, pinned_workdir)?;
        // Per-run temp dir for the `--output-last-message` file. It is
        // self-contained and never touches the user's global Codex config.
        let tmp = RunTempDir::create("vyane-codex-")?;
        let last_message_path = tmp.path().join("last-message.txt");
        let last_message_str = last_message_path.to_string_lossy().to_string();

        let argv = build_argv_scoped(&job, &last_message_str, job.protocol, pinned_workdir)?;
        let resuming = job.resume.as_ref().map(|s| !s.is_empty()).unwrap_or(false);
        // On resume, Codex restores the native session cwd. Do not also set the
        // process cwd from the new job, or runtime cwd may diverge from argv.
        let process_cwd = if resuming {
            None
        } else {
            job.workdir.as_deref()
        };

        // Materialize the child env: scrubbed baseline + policy inject + the API
        // key injection. Injection wins; the parent env is never inherited.
        let mut policy = job.env.clone();
        for (k, v) in endpoint_injections(job.endpoint.as_ref()) {
            policy.inject.insert(k, v);
        }
        let env = materialize_env(&policy, parent_env_snapshot());

        tracing::debug!(
            harness = "codex-cli",
            argc = argv.len(),
            env_keys = %env_key_list(&env),
            "spawning codex-cli harness"
        );

        let result = run_capture_with_pinned(
            &self.bin,
            &argv,
            process_cwd,
            pinned_workdir,
            &env,
            RunControl::new(cancel, job.timeout, job.harness_lifecycle_reporter.clone())
                .with_spawn_authority(spawn_authority.cloned()),
        )
        .await?;

        match result.termination {
            Termination::Cancelled => Err(VyaneError::cancelled()),
            Termination::TimedOut => Err(VyaneError::new(
                ErrorKind::Timeout,
                "codex-cli harness timed out",
            )),
            Termination::Exited(code) => {
                if code == 0 {
                    let events = parse_codex_events(&result.stdout);
                    // Read the authoritative final answer from the -o file.
                    // A zero exit without it is a harness failure, not an empty
                    // successful answer.
                    let last = tokio::fs::read_to_string(last_message_path.as_path())
                        .await
                        .map_err(|e| {
                            VyaneError::with_source(
                                ErrorKind::HarnessFailed,
                                format!(
                                    "codex-cli exited successfully but expected last-message file `{}` was not readable: {e}",
                                    last_message_path.display()
                                ),
                                e,
                            )
                        })?;
                    let parsed = combine_codex(&last, events);
                    Ok(HarnessOutcome {
                        text: parsed.text,
                        native_session_id: parsed.native_session_id,
                        usage: parsed.usage,
                        exit_code: code,
                        duration: result.duration,
                    })
                } else {
                    Err(VyaneError::new(
                        ErrorKind::HarnessFailed,
                        format!(
                            "codex-cli exited with code {code}: {}",
                            stderr_tail(&result.stderr)
                        ),
                    ))
                }
            }
        }
    }

    async fn run_stream_with_context(
        &self,
        job: HarnessJob,
        pinned_workdir: Option<&PinnedWorkdir>,
        spawn_authority: Option<&HarnessSpawnAuthority>,
        cancel: CancellationToken,
        on_event: Box<dyn FnMut(HarnessStreamEvent) + Send + Sync>,
    ) -> Result<HarnessOutcome> {
        reject_pinned_resume(&job, pinned_workdir)?;
        let tmp = RunTempDir::create("vyane-codex-")?;
        let last_message_path = tmp.path().join("last-message.txt");
        let last_message_str = last_message_path.to_string_lossy().to_string();

        let argv = build_argv_scoped(&job, &last_message_str, job.protocol, pinned_workdir)?;
        let resuming = job.resume.as_ref().map(|s| !s.is_empty()).unwrap_or(false);
        let process_cwd = if resuming {
            None
        } else {
            job.workdir.as_deref()
        };

        let mut policy = job.env.clone();
        for (k, v) in endpoint_injections(job.endpoint.as_ref()) {
            policy.inject.insert(k, v);
        }
        let env = materialize_env(&policy, parent_env_snapshot());

        tracing::debug!(
            harness = "codex-cli",
            mode = "stream",
            argc = argv.len(),
            env_keys = %env_key_list(&env),
            "spawning codex-cli harness (streaming)"
        );

        // The stdout drain owns this callback and invokes it sequentially, so
        // no mutex or lossy try_lock bridge is needed. The tool-name index
        // lives in the same callback for that reason.
        let mut on_event = on_event;
        let mut names = ToolNameIndex::new();

        let result = run_stream_capture_with_pinned(
            &self.bin,
            &argv,
            process_cwd,
            pinned_workdir,
            &env,
            RunControl::new(cancel, job.timeout, job.harness_lifecycle_reporter.clone())
                .with_spawn_authority(spawn_authority.cloned()),
            Box::new(move |line: &str| {
                for event in parse_stream_line_with(line, &mut names) {
                    on_event(event);
                }
            }),
        )
        .await?;

        self.classify_result(result, &last_message_path).await
    }
}

fn reject_pinned_resume(job: &HarnessJob, pinned_workdir: Option<&PinnedWorkdir>) -> Result<()> {
    if pinned_workdir.is_some()
        && job
            .resume
            .as_ref()
            .is_some_and(|session| !session.is_empty())
    {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "codex-cli mutating resume requires an exact NativeSessionDomain",
        ));
    }
    Ok(())
}

impl CodexCliHarness {
    /// Classify a RunResult (shared by run + run_stream).
    async fn classify_result(
        &self,
        result: RunResult,
        last_message_path: &std::path::Path,
    ) -> Result<HarnessOutcome> {
        match result.termination {
            Termination::Cancelled => Err(VyaneError::cancelled()),
            Termination::TimedOut => Err(VyaneError::new(
                ErrorKind::Timeout,
                "codex-cli harness timed out",
            )),
            Termination::Exited(code) => {
                if code == 0 {
                    let events = parse_codex_events(&result.stdout);
                    let last = tokio::fs::read_to_string(last_message_path)
                        .await
                        .map_err(|e| {
                            VyaneError::with_source(
                                ErrorKind::HarnessFailed,
                                format!(
                                    "codex-cli exited successfully but expected last-message file `{}` was not readable: {e}",
                                    last_message_path.display()
                                ),
                                e,
                            )
                        })?;
                    let parsed = combine_codex(&last, events);
                    Ok(HarnessOutcome {
                        text: parsed.text,
                        native_session_id: parsed.native_session_id,
                        usage: parsed.usage,
                        exit_code: code,
                        duration: result.duration,
                    })
                } else {
                    Err(VyaneError::new(
                        ErrorKind::HarnessFailed,
                        format!(
                            "codex-cli exited with code {code}: {}",
                            stderr_tail(&result.stderr)
                        ),
                    ))
                }
            }
        }
    }
}

/// Last ~200 chars of stderr, single-lined, for an error message.
fn stderr_tail(stderr: &str) -> String {
    let s = stderr.trim().replace('\n', " ");
    if s.len() <= 200 {
        s
    } else {
        let tail = s
            .chars()
            .rev()
            .take(200)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<String>();
        format!("...{tail}")
    }
}

/// Small standard-library temp dir guard.
///
/// `tempfile` is intentionally only a dev-dependency in this work package, so
/// production code uses a tiny per-run directory helper instead.
#[derive(Debug)]
struct RunTempDir {
    path: std::path::PathBuf,
}

impl RunTempDir {
    fn create(prefix: &str) -> Result<Self> {
        use std::sync::atomic::{AtomicU64, Ordering};

        static COUNTER: AtomicU64 = AtomicU64::new(0);

        let base = std::env::temp_dir();
        let pid = std::process::id();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);

        for _ in 0..16 {
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = base.join(format!("{prefix}{pid}-{now}-{n}"));
            match std::fs::create_dir(&path) {
                Ok(()) => {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        let _ =
                            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700));
                    }
                    return Ok(Self { path });
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => {
                    return Err(VyaneError::with_source(
                        ErrorKind::Io,
                        "failed to create codex temp dir",
                        e,
                    ));
                }
            }
        }

        Err(VyaneError::new(
            ErrorKind::Io,
            "failed to create unique codex temp dir",
        ))
    }

    fn path(&self) -> &std::path::Path {
        &self.path
    }
}

impl Drop for RunTempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use vyane_core::env::EnvPolicy;
    use vyane_core::target::{AuthMaterial, AuthStyle, ModelId, Secret};
    use vyane_core::task::{Effort, GenParams};

    fn job(prompt: &str) -> HarnessJob {
        HarnessJob {
            prompt: prompt.into(),
            model: ModelId::new(""),
            protocol: Protocol::OpenaiResponses,
            endpoint: None,
            params: GenParams::default(),
            workdir: None,
            sandbox: Sandbox::ReadOnly,
            resume: None,
            env: EnvPolicy::scrubbed(),
            timeout: None,
            harness_lifecycle_reporter: None,
        }
    }

    #[test]
    fn argv_fresh_read_only() {
        let j = job("hi");
        let a = build_argv(&j, "/tmp/lm.txt", Protocol::OpenaiResponses).unwrap();
        assert_eq!(a[0], "--ask-for-approval");
        assert_eq!(a[1], "never");
        assert!(a.windows(2).any(|w| w == ["--sandbox", "read-only"]));
        assert!(a.iter().any(|x| x == "exec"));
        assert!(a.windows(2).any(|w| w == ["-o", "/tmp/lm.txt"]));
        assert!(a.iter().any(|x| x == "--json"));
        assert!(a.iter().any(|x| x == "--skip-git-repo-check"));
        assert!(a.iter().any(|x| x == "--ignore-user-config"));
        // Prompt is last, guarded by `--`.
        assert_eq!(a[a.len() - 2], "--");
        assert_eq!(a[a.len() - 1], "hi");
        assert!(!a.iter().any(|x| x == "resume"));
    }

    #[test]
    fn argv_sandbox_write_and_full_map_correctly() {
        let mut j = job("x");
        j.sandbox = Sandbox::Write;
        let a = build_argv(&j, "/tmp/lm", Protocol::OpenaiResponses).unwrap();
        assert!(a.windows(2).any(|w| w == ["--sandbox", "workspace-write"]));

        j.sandbox = Sandbox::Full;
        let a = build_argv(&j, "/tmp/lm", Protocol::OpenaiResponses).unwrap();
        assert!(
            a.windows(2)
                .any(|w| w == ["--sandbox", "danger-full-access"])
        );
    }

    #[test]
    fn argv_resume_puts_session_id_after_resume() {
        let mut j = job("continue");
        j.resume = Some("thread-77".into());
        let a = build_argv(&j, "/tmp/lm", Protocol::OpenaiResponses).unwrap();
        let resume_pos = a.iter().position(|x| x == "resume").unwrap();
        assert_eq!(a[resume_pos - 1], "exec");
        assert!(a.windows(2).any(|w| w == ["--sandbox", "read-only"]));
        assert!(
            a.windows(2)
                .any(|w| w == ["--ignore-user-config", "thread-77"])
        );
        // No -C on resume (session cwd is reused).
        assert!(!a.iter().any(|x| x == "-C"));
    }

    #[test]
    fn argv_fresh_with_workdir_and_model() {
        let mut j = job("build");
        j.model = ModelId::new("gpt-5.5");
        j.workdir = Some("/tmp/proj".into());
        let a = build_argv(&j, "/tmp/lm", Protocol::OpenaiResponses).unwrap();
        assert!(a.windows(2).any(|w| w == ["-C", "/tmp/proj"]));
        assert!(a.windows(2).any(|w| w == ["--model", "gpt-5.5"]));
    }

    #[test]
    fn argv_effort_maps_for_fresh_and_resume_before_exec() {
        for (effort, expected) in [
            (Effort::Low, r#"model_reasoning_effort="low""#),
            (Effort::Medium, r#"model_reasoning_effort="medium""#),
            (Effort::High, r#"model_reasoning_effort="high""#),
            (Effort::Xhigh, r#"model_reasoning_effort="xhigh""#),
        ] {
            let mut fresh = job("go");
            fresh.params.effort = Some(effort);
            let fresh_argv = build_argv(&fresh, "/tmp/lm", Protocol::OpenaiResponses).unwrap();
            let config_pos = fresh_argv
                .windows(2)
                .position(|window| window == ["-c", expected])
                .expect("effort config override should be present");
            let exec_pos = fresh_argv.iter().position(|arg| arg == "exec").unwrap();
            assert!(config_pos < exec_pos);

            let mut resumed = fresh.clone();
            resumed.resume = Some("thread-77".into());
            let resumed_argv = build_argv(&resumed, "/tmp/lm", Protocol::OpenaiResponses).unwrap();
            let config_pos = resumed_argv
                .windows(2)
                .position(|window| window == ["-c", expected])
                .expect("resume effort config override should be present");
            let exec_pos = resumed_argv.iter().position(|arg| arg == "exec").unwrap();
            assert!(config_pos < exec_pos);
            assert_eq!(resumed_argv[exec_pos + 1], "resume");
        }
    }

    #[test]
    fn provider_config_defines_and_selects_inline() {
        let ep = Endpoint {
            base_url: "https://relay.example/v1".into(),
            auth: Some(AuthMaterial {
                style: AuthStyle::Bearer,
                secret: Secret::new("k"),
            }),
        };
        let args = provider_config_args(Some(&ep), Protocol::OpenaiResponses).unwrap();
        let joined = args.join(" ");
        assert!(joined.contains(r#"model_providers.vyane.base_url="https://relay.example/v1""#));
        assert!(joined.contains(r#"model_providers.vyane.wire_api="responses""#));
        assert!(joined.contains(r#"model_providers.vyane.env_key="OPENAI_API_KEY""#));
        assert!(joined.contains(r#"model_provider="vyane""#));
    }

    #[test]
    fn provider_config_chat_protocol_emits_chat_wire_api() {
        let ep = Endpoint {
            base_url: "https://relay.example/v1".into(),
            auth: None,
        };
        let args = provider_config_args(Some(&ep), Protocol::OpenaiChat).unwrap();
        assert!(
            args.join(" ")
                .contains(r#"model_providers.vyane.wire_api="chat""#)
        );
        // No auth ⇒ no env_key emitted.
        assert!(!args.join(" ").contains("env_key"));
    }

    #[test]
    fn provider_config_none_endpoint_is_empty() {
        assert!(
            provider_config_args(None, Protocol::OpenaiResponses)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn provider_config_anthropic_protocol_is_unsupported() {
        let err = provider_config_args(None, Protocol::AnthropicMessages).unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(err.message.contains("anthropic_messages / codex-cli"));
    }

    #[test]
    fn endpoint_injection_puts_key_in_openai_api_key() {
        let ep = Endpoint {
            base_url: "https://relay.example/v1".into(),
            auth: Some(AuthMaterial {
                style: AuthStyle::Bearer,
                secret: Secret::new("test-api-key"),
            }),
        };
        let inj = endpoint_injections(Some(&ep));
        assert_eq!(
            inj,
            vec![(ENV_API_KEY.to_string(), Secret::new("test-api-key"))]
        );
    }

    #[test]
    fn endpoint_injection_none_is_empty() {
        assert!(endpoint_injections(None).is_empty());
    }

    #[test]
    fn stream_line_reads_completed_agent_message() {
        let events = parse_stream_line(
            r#"{"type":"item.completed","item":{"id":"item_0","type":"agent_message","text":"final text"}}"#,
        );

        assert_eq!(events.len(), 1);
        assert!(matches!(&events[0], HarnessStreamEvent::Delta(text) if text == "final text"));
    }

    #[test]
    fn stream_line_reads_completed_command_as_tool_use() {
        let events = parse_stream_line(
            r#"{"type":"item.completed","item":{"type":"command_execution","command":"cargo test","exit_code":0}}"#,
        );

        assert_eq!(events.len(), 1);
        assert!(matches!(
            &events[0],
            HarnessStreamEvent::ToolUse { name, summary }
                if name == "command_execution" && summary == "cargo test"
        ));
    }

    #[test]
    fn stream_line_supports_response_item_and_event_msg_envelopes() {
        let response = parse_stream_line(
            r#"{"type":"response_item","payload":{"type":"message","content":[{"type":"output_text","text":"hello"}]}}"#,
        );
        assert!(matches!(&response[..], [HarnessStreamEvent::Delta(text)] if text == "hello"));

        let event_msg = parse_stream_line(
            r#"{"type":"event_msg","payload":{"type":"exec_command_begin","command":"rg TODO"}}"#,
        );
        assert!(matches!(
            &event_msg[..],
            [HarnessStreamEvent::ToolUse { name, summary }]
                if name == "exec_command" && summary == "rg TODO"
        ));
    }

    #[test]
    fn stream_line_emits_reasoning_and_a_bounded_tool_result_after_tool_use() {
        let empty = parse_stream_line(
            r#"{"type":"item.completed","item":{"type":"reasoning","text":"   "}}"#,
        );
        assert!(empty.is_empty(), "{empty:?}");

        let reasoning = parse_stream_line(
            r#"{"type":"item.completed","item":{"type":"reasoning","text":"","summary":[{"type":"summary_text","text":"plan the edit"}]}}"#,
        );
        assert!(
            matches!(&reasoning[..], [HarnessStreamEvent::ReasoningDelta(text)] if text == "plan the edit")
        );

        let command = parse_stream_line(
            r#"{"type":"item.completed","item":{"type":"command_execution","command":"cargo test","aggregated_output":"ok\n","exit_code":0}}"#,
        );
        assert_eq!(command.len(), 2, "{command:?}");
        assert!(matches!(
            &command[0],
            HarnessStreamEvent::ToolUse { name, summary }
                if name == "command_execution" && summary == "cargo test"
        ));
        assert!(matches!(
            &command[1],
            HarnessStreamEvent::ToolResult { name, summary, is_error: false }
                if name == "command_execution" && summary == "ok"
        ));

        let long = "y".repeat(500);
        let failed = parse_stream_line(&format!(
            r#"{{"type":"event_msg","payload":{{"type":"exec_command_end","stdout":"{long}\ntrail","exit_code":2}}}}"#
        ));
        assert_eq!(failed.len(), 1, "{failed:?}");
        match &failed[0] {
            HarnessStreamEvent::ToolResult {
                name,
                summary,
                is_error,
            } => {
                assert_eq!(name, "exec_command");
                assert!(*is_error);
                assert_eq!(summary.chars().count(), 203);
                assert!(summary.ends_with("..."));
                assert!(!summary.contains("trail"));
            }
            other => panic!("expected tool result, got {other:?}"),
        }
        assert!(
            parse_stream_line(
                r#"{"type":"event_msg","payload":{"type":"exec_command_end","stdout":"","exit_code":0}}"#,
            )
            .is_empty()
        );

        let response = parse_stream_line(
            r#"{"type":"response_item","payload":{"type":"message","content":[{"type":"reasoning_text","text":"think"},{"type":"output_text","text":"hello"}]}}"#,
        );
        assert_eq!(response.len(), 2, "{response:?}");
        assert!(
            matches!(&response[0], HarnessStreamEvent::ReasoningDelta(text) if text == "think")
        );
        assert!(matches!(&response[1], HarnessStreamEvent::Delta(text) if text == "hello"));
    }

    fn feed_lines(lines: &[&str]) -> Vec<HarnessStreamEvent> {
        let mut names = ToolNameIndex::new();
        let mut events = Vec::new();
        for line in lines {
            events.extend(parse_stream_line_with(line, &mut names));
        }
        events
    }

    #[test]
    fn stream_resolves_function_call_output_to_the_called_tool_name() {
        let events = feed_lines(&[
            r#"{"type":"item.completed","item":{"type":"reasoning","text":"plan the edit"}}"#,
            r#"{"type":"item.completed","item":{"type":"function_call","name":"read_file","call_id":"call_1","arguments":"{\"path\":\"a.rs\"}"}}"#,
            r#"{"type":"item.completed","item":{"type":"function_call_output","call_id":"call_1","output":"fn main"}}"#,
            r#"{"type":"item.completed","item":{"type":"agent_message","text":"done"}}"#,
        ]);
        assert_eq!(events.len(), 4, "{events:?}");
        assert!(
            matches!(&events[0], HarnessStreamEvent::ReasoningDelta(text) if text == "plan the edit")
        );
        assert!(matches!(
            &events[1],
            HarnessStreamEvent::ToolUse { name, summary }
                if name == "read_file" && summary == r#"{"path":"a.rs"}"#
        ));
        assert!(matches!(
            &events[2],
            HarnessStreamEvent::ToolResult { name, summary, is_error: false }
                if name == "read_file" && summary == "fn main"
        ));
        assert!(matches!(&events[3], HarnessStreamEvent::Delta(text) if text == "done"));

        let response = feed_lines(&[
            r#"{"type":"response_item","payload":{"type":"function_call","name":"read_file","call_id":"call_9","arguments":"{}"}}"#,
            r#"{"type":"response_item","payload":{"type":"function_call_output","call_id":"call_9","name":"call_9","output":"body"}}"#,
        ]);
        assert!(matches!(
            &response[0],
            HarnessStreamEvent::ToolUse { name, .. } if name == "read_file"
        ));
        assert!(matches!(
            &response[1],
            HarnessStreamEvent::ToolResult { name, summary, is_error: false }
                if name == "read_file" && summary == "body"
        ));
    }

    #[test]
    fn stream_unknown_function_call_id_falls_back_to_the_id() {
        let events = feed_lines(&[
            r#"{"type":"response_item","payload":{"type":"function_call_output","call_id":"call_missing","output":"nope"}}"#,
        ]);
        assert!(matches!(
            &events[..],
            [HarnessStreamEvent::ToolResult { name, summary, is_error: false }]
                if name == "call_missing" && summary == "nope"
        ));
    }

    #[test]
    fn stream_tool_name_index_evicts_the_oldest_call_without_panic() {
        let mut names = ToolNameIndex::new();
        let limit = crate::agent_stream::TOOL_NAME_INDEX_LIMIT;
        for i in 0..=limit {
            let line = serde_json::json!({
                "type": "item.completed",
                "item": {
                    "type": "function_call",
                    "name": format!("tool-{i}"),
                    "call_id": format!("call-{i}"),
                    "arguments": "{}"
                }
            })
            .to_string();
            let events = parse_stream_line_with(&line, &mut names);
            let expected = format!("tool-{i}");
            assert!(
                matches!(
                    &events[..],
                    [HarnessStreamEvent::ToolUse { name, .. }] if name == &expected
                ),
                "{events:?}"
            );
        }
        assert_eq!(names.len(), limit);

        let stale = parse_stream_line_with(
            r#"{"type":"item.completed","item":{"type":"function_call_output","call_id":"call-0","output":"stale"}}"#,
            &mut names,
        );
        assert!(matches!(
            &stale[..],
            [HarnessStreamEvent::ToolResult { name, summary, is_error: false }]
                if name == "call-0" && summary == "stale"
        ));

        let fresh_line = format!(
            r#"{{"type":"item.completed","item":{{"type":"function_call_output","call_id":"call-{limit}","output":"fresh"}}}}"#
        );
        let fresh = parse_stream_line_with(&fresh_line, &mut names);
        let expected = format!("tool-{limit}");
        assert!(
            matches!(
                &fresh[..],
                [HarnessStreamEvent::ToolResult { name, summary, is_error: false }]
                    if name == &expected && summary == "fresh"
            ),
            "{fresh:?}"
        );
    }
}
