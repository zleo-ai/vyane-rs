//! Reverse permission channel for `vyane acp`.
//!
//! Before the canned demo tool call runs, the agent can ask the client for
//! permission with a JSON-RPC `session/request_permission` request and wait for
//! the reply. The gate is closed by default.
//!
//! `VYANE_ACP_PERMISSION` selects the mode:
//!
//! - unset, empty, `deny`, or any value that is not `ask` (case-insensitive):
//!   the agent never asks. The legacy canned stream is left byte for byte as
//!   it was, and no request is sent. An unknown value is a deny, never an ask.
//! - `ask`: the agent asks once per demo tool call and runs the call only on
//!   an explicit allow.
//!
//! `VYANE_ACP_PERMISSION_TIMEOUT_MS` bounds the wait in `ask` mode. It takes a
//! whole number of milliseconds between 1 and 600000 and defaults to 60000. A
//! value outside that range, or one that does not parse, keeps the default.
//!
//! The decision is fail-closed. Only a `selected` outcome that names the
//! allow option offered by the agent allows the call. A reject, a client
//! `cancelled` outcome, a JSON-RPC error, a malformed or unknown reply, a
//! timeout, and a closed connection all deny it. A denied call emits one
//! `failed` tool-call update and nothing else for that tool.
//!
//! Denial text is built from fixed labels only. It never repeats a string the
//! client sent or any part of the tool arguments, and the arguments in the
//! permission request itself are passed through [`redact`] first.

use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::oneshot;
use uuid::Uuid;

use super::CancelGate;

const METHOD: &str = "session/request_permission";
const ALLOW_OPTION_ID: &str = "allow-once";
const REJECT_OPTION_ID: &str = "reject-once";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_TIMEOUT_MS: u64 = 600_000;
const RAW_INPUT_CHARS: usize = 200;
const REDACTED: &str = "[redacted]";

/// Read from the environment once, when the shell starts.
const MODE_VAR: &str = "VYANE_ACP_PERMISSION";
const TIMEOUT_VAR: &str = "VYANE_ACP_PERMISSION_TIMEOUT_MS";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Deny,
    Ask,
}

/// Whether the shell asks the client, and how long it waits.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Policy {
    mode: Mode,
    timeout: Duration,
}

impl Policy {
    /// The closed gate: never ask.
    #[cfg(test)]
    pub(crate) const fn deny() -> Self {
        Self {
            mode: Mode::Deny,
            timeout: DEFAULT_TIMEOUT,
        }
    }

    pub(crate) fn from_env() -> Self {
        Self::from_values(
            std::env::var(MODE_VAR).ok().as_deref(),
            std::env::var(TIMEOUT_VAR).ok().as_deref(),
        )
    }

    fn from_values(mode: Option<&str>, timeout_ms: Option<&str>) -> Self {
        let mode = match mode {
            Some(value) if value.trim().eq_ignore_ascii_case("ask") => Mode::Ask,
            _ => Mode::Deny,
        };
        let timeout = timeout_ms
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|millis| (1..=MAX_TIMEOUT_MS).contains(millis))
            .map_or(DEFAULT_TIMEOUT, Duration::from_millis);
        Self { mode, timeout }
    }

    pub(crate) fn asks(&self) -> bool {
        self.mode == Mode::Ask
    }

    pub(crate) fn timeout(&self) -> Duration {
        self.timeout
    }
}

/// The tool call the agent wants to run.
pub(crate) struct ToolCall<'a> {
    pub(crate) id: &'a str,
    pub(crate) title: &'a str,
    pub(crate) kind: &'a str,
    /// Free text the call was made from. It reaches the client only after
    /// [`redact`] and a length cap.
    pub(crate) prompt: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DenyReason {
    Rejected,
    ClientCancelled,
    ClientError,
    InvalidResponse,
    UnknownOption,
    TimedOut,
    Disconnected,
}

impl DenyReason {
    /// Fixed text. Nothing the client sent is ever copied into it.
    fn label(self) -> &'static str {
        match self {
            Self::Rejected => "rejected by the client",
            Self::ClientCancelled => "cancelled by the client",
            Self::ClientError => "the client returned an error",
            Self::InvalidResponse => "the client reply was not valid",
            Self::UnknownOption => "the client chose an option that was not offered",
            Self::TimedOut => "no answer before the time limit",
            Self::Disconnected => "the client connection closed",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    Allow,
    Deny(DenyReason),
    /// The turn itself was cancelled while the request was open.
    Cancelled,
}

/// The agent-to-client request and the slot its reply is routed to.
pub(crate) struct PermissionRequest {
    frame: Value,
    pending: PendingPermission,
}

impl PermissionRequest {
    pub(crate) fn into_parts(self) -> (Value, PendingPermission) {
        (self.frame, self.pending)
    }
}

/// An open request, waiting for the client reply with the same id.
pub(crate) struct PendingPermission {
    request_id: Value,
    reply: oneshot::Sender<Value>,
}

/// Hand a reply to the open request when `line` is a JSON-RPC response with
/// its id. Any other line is not consumed.
pub(crate) fn route_response(pending: &mut Option<PendingPermission>, line: &str) -> bool {
    let Some(current) = pending.as_ref() else {
        return false;
    };
    let Ok(value) = serde_json::from_str::<Value>(line.trim()) else {
        return false;
    };
    let Some(object) = value.as_object() else {
        return false;
    };
    if object.contains_key("method") || object.get("id") != Some(&current.request_id) {
        return false;
    }
    if let Some(open) = pending.take() {
        // The turn may have given up already (timeout or cancel).
        let _ = open.reply.send(value);
    }
    true
}

/// Ask the client and wait. `send` hands the request to the writer and reports
/// whether it was accepted.
pub(crate) async fn request(
    session_id: &str,
    tool: &ToolCall<'_>,
    timeout: Duration,
    gate: &CancelGate,
    send: impl FnOnce(PermissionRequest) -> bool,
) -> Decision {
    if gate.is_cancelled() {
        return Decision::Cancelled;
    }
    let request_id = json!(format!("vyane-permission-{}", Uuid::now_v7()));
    let (reply, mut answer) = oneshot::channel();
    let frame = build_request(&request_id, session_id, tool);
    let pending = PendingPermission { request_id, reply };
    if !send(PermissionRequest { frame, pending }) {
        return Decision::Deny(DenyReason::Disconnected);
    }
    tokio::select! {
        biased;
        reply = &mut answer => match reply {
            Ok(message) => parse_response(&message),
            Err(_) => Decision::Deny(DenyReason::Disconnected),
        },
        cancelled = gate.pause(timeout) => {
            if cancelled {
                Decision::Cancelled
            } else {
                Decision::Deny(DenyReason::TimedOut)
            }
        }
    }
}

fn build_request(request_id: &Value, session_id: &str, tool: &ToolCall<'_>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": METHOD,
        "params": {
            "sessionId": session_id,
            "toolCall": {
                "toolCallId": tool.id,
                "title": tool.title,
                "kind": tool.kind,
                "status": "pending",
                "rawInput": { "prompt": safe_excerpt(tool.prompt) }
            },
            "options": [
                {
                    "optionId": ALLOW_OPTION_ID,
                    "name": "Allow once",
                    "kind": "allow_once"
                },
                {
                    "optionId": REJECT_OPTION_ID,
                    "name": "Reject",
                    "kind": "reject_once"
                }
            ]
        }
    })
}

fn safe_excerpt(text: &str) -> String {
    redact(text.trim()).chars().take(RAW_INPUT_CHARS).collect()
}

/// Read a client reply. Anything but an explicit selection of the allow option
/// that was offered is a denial.
fn parse_response(message: &Value) -> Decision {
    if message.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Decision::Deny(DenyReason::InvalidResponse);
    }
    if message.get("error").is_some() {
        return Decision::Deny(DenyReason::ClientError);
    }
    let Some(outcome) = message
        .get("result")
        .and_then(|result| result.get("outcome"))
        .and_then(Value::as_object)
    else {
        return Decision::Deny(DenyReason::InvalidResponse);
    };
    match outcome.get("outcome").and_then(Value::as_str) {
        Some("selected") => match outcome.get("optionId").and_then(Value::as_str) {
            Some(ALLOW_OPTION_ID) => Decision::Allow,
            Some(REJECT_OPTION_ID) => Decision::Deny(DenyReason::Rejected),
            Some(_) => Decision::Deny(DenyReason::UnknownOption),
            None => Decision::Deny(DenyReason::InvalidResponse),
        },
        Some("cancelled") => Decision::Deny(DenyReason::ClientCancelled),
        _ => Decision::Deny(DenyReason::InvalidResponse),
    }
}

/// The one update emitted for a denied call.
pub(crate) fn denied_update(session_id: &str, tool: &ToolCall<'_>, reason: DenyReason) -> Value {
    super::session_update(
        session_id,
        json!({
            "sessionUpdate": "tool_call",
            "toolCallId": tool.id,
            "title": tool.title,
            "kind": tool.kind,
            "status": "failed",
            "content": [{
                "type": "content",
                "content": {
                    "type": "text",
                    "text": format!("permission denied: {}", reason.label())
                }
            }]
        }),
    )
}

const SECRET_PREFIXES: &[&str] = &[
    "sk-",
    "sk_",
    "pk_",
    "rk_",
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "github_pat_",
    "xoxb-",
    "xoxp-",
    "xoxa-",
    "xoxs-",
    "glpat-",
    "hf_",
    "npm_",
    "AKIA",
    "ASIA",
    "AIza",
    "eyJ",
];
const SECRET_KEY_SUFFIXES: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "apikey",
    "privatekey",
    "accesskey",
    "authorization",
    "credential",
    "credentials",
    "bearer",
];

/// Mask text that looks like a key or token: known credential prefixes, long
/// mixed letter and digit runs, and the value after a name such as `password`,
/// `token`, or `Authorization`. It errs toward masking.
pub(crate) fn redact(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut mask_value = false;
    for (is_word, segment) in segments(text) {
        if !is_word {
            if mask_value && !segment.chars().all(is_value_separator) {
                mask_value = false;
            }
            out.push_str(segment);
            continue;
        }
        let core = segment.trim_end_matches(is_word_edge);
        let tail = &segment[core.len()..];
        if is_secret_key(core) || (mask_value && core.eq_ignore_ascii_case("basic")) {
            // Keep the name; mask what follows it. `Authorization: Bearer x`
            // and `Authorization: Basic x` keep the mask armed across the
            // scheme word.
            mask_value = true;
            out.push_str(segment);
        } else if mask_value || looks_secret(core) {
            mask_value = false;
            out.push_str(REDACTED);
            out.push_str(tail);
        } else {
            out.push_str(segment);
        }
    }
    out
}

fn segments(text: &str) -> Vec<(bool, &str)> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut current: Option<bool> = None;
    for (index, ch) in text.char_indices() {
        let word = is_word_char(ch);
        match current {
            Some(kind) if kind == word => {}
            Some(kind) => {
                parts.push((kind, &text[start..index]));
                start = index;
                current = Some(word);
            }
            None => current = Some(word),
        }
    }
    if let Some(kind) = current {
        parts.push((kind, &text[start..]));
    }
    parts
}

fn is_word_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '+' | '/' | '.' | '~')
}

fn is_word_edge(ch: char) -> bool {
    matches!(ch, '.' | '-' | '_' | '/' | '+' | '~')
}

fn is_value_separator(ch: char) -> bool {
    matches!(
        ch,
        ' ' | '\t' | '=' | ':' | '"' | '\'' | '[' | ']' | '{' | '}'
    )
}

fn is_secret_key(word: &str) -> bool {
    let normalized: String = word
        .chars()
        .filter(|ch| !matches!(ch, '-' | '_'))
        .map(|ch| ch.to_ascii_lowercase())
        .collect();
    SECRET_KEY_SUFFIXES
        .iter()
        .any(|suffix| normalized.ends_with(suffix))
}

fn looks_secret(word: &str) -> bool {
    if word.len() >= 10
        && SECRET_PREFIXES
            .iter()
            .any(|prefix| word.starts_with(prefix))
    {
        return true;
    }
    if word.len() < 24 || word.contains('.') {
        return false;
    }
    let digits = word.chars().filter(char::is_ascii_digit).count();
    let letters = word.chars().filter(char::is_ascii_alphabetic).count();
    digits >= 2 && letters >= 2
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const SAMPLE: &str = "sk-live-4f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c";

    fn tool(prompt: &str) -> ToolCall<'_> {
        ToolCall {
            id: "tc-1",
            title: "stub.echo",
            kind: "other",
            prompt,
        }
    }

    fn reply(result: Value) -> Value {
        json!({ "jsonrpc": "2.0", "id": "x", "result": result })
    }

    #[test]
    fn mode_defaults_to_deny_and_only_ask_opens_the_gate() {
        assert!(!Policy::from_values(None, None).asks());
        for value in [
            "", "deny", "DENY", "allow", "yes", "1", "true", "asks", "ask me",
        ] {
            assert!(!Policy::from_values(Some(value), None).asks(), "{value:?}");
        }
        for value in ["ask", "ASK", " ask\n"] {
            assert!(Policy::from_values(Some(value), None).asks(), "{value:?}");
        }
        assert!(!Policy::deny().asks());
    }

    #[test]
    fn timeout_parses_within_bounds_and_defaults_otherwise() {
        let parse = |value: Option<&str>| Policy::from_values(Some("ask"), value).timeout();
        assert_eq!(parse(None), DEFAULT_TIMEOUT);
        assert_eq!(parse(Some("250")), Duration::from_millis(250));
        for value in ["0", "-1", "abc", "", "600001", "1.5"] {
            assert_eq!(parse(Some(value)), DEFAULT_TIMEOUT, "{value:?}");
        }
        assert_eq!(parse(Some("600000")), Duration::from_millis(600_000));
    }

    #[test]
    fn request_carries_tool_call_and_both_options_with_redacted_input() {
        let prompt = format!("deploy with {SAMPLE} now");
        let frame = build_request(&json!("r1"), "sess", &tool(&prompt));
        assert_eq!(frame["method"], "session/request_permission");
        assert_eq!(frame["id"], "r1");
        assert_eq!(frame["params"]["sessionId"], "sess");
        let call = &frame["params"]["toolCall"];
        assert_eq!(call["toolCallId"], "tc-1");
        assert_eq!(call["title"], "stub.echo");
        assert_eq!(call["status"], "pending");
        let kinds: Vec<&str> = frame["params"]["options"]
            .as_array()
            .unwrap()
            .iter()
            .map(|option| option["kind"].as_str().unwrap())
            .collect();
        assert_eq!(kinds, ["allow_once", "reject_once"]);
        assert!(!frame.to_string().contains(SAMPLE), "{frame}");
        assert!(frame.to_string().contains(REDACTED));
    }

    #[test]
    fn only_selecting_the_allow_option_allows() {
        let selected =
            |id: &str| reply(json!({ "outcome": { "outcome": "selected", "optionId": id } }));
        assert_eq!(parse_response(&selected("allow-once")), Decision::Allow);
        assert_eq!(
            parse_response(&selected("reject-once")),
            Decision::Deny(DenyReason::Rejected)
        );
        for unknown in ["allow", "allow-always", "ALLOW-ONCE", "", "reject-once "] {
            assert_eq!(
                parse_response(&selected(unknown)),
                Decision::Deny(DenyReason::UnknownOption),
                "{unknown:?}"
            );
        }
        assert_eq!(
            parse_response(&reply(json!({ "outcome": { "outcome": "cancelled" } }))),
            Decision::Deny(DenyReason::ClientCancelled)
        );
    }

    #[test]
    fn malformed_replies_deny() {
        let invalid = Decision::Deny(DenyReason::InvalidResponse);
        for message in [
            json!({ "jsonrpc": "2.0", "id": "x" }),
            json!({ "id": "x", "result": { "outcome": { "outcome": "selected", "optionId": "allow-once" } } }),
            reply(json!({})),
            reply(json!({ "outcome": "selected" })),
            reply(json!({ "outcome": { "outcome": "selected" } })),
            reply(json!({ "outcome": { "outcome": "selected", "optionId": 7 } })),
            reply(json!({ "outcome": { "outcome": "approved", "optionId": "allow-once" } })),
            reply(Value::Null),
        ] {
            assert_eq!(parse_response(&message), invalid, "{message}");
        }
        let error =
            json!({ "jsonrpc": "2.0", "id": "x", "error": { "code": -1, "message": SAMPLE } });
        assert_eq!(
            parse_response(&error),
            Decision::Deny(DenyReason::ClientError)
        );
        let both = json!({
            "jsonrpc": "2.0",
            "id": "x",
            "error": { "code": -1, "message": "no" },
            "result": { "outcome": { "outcome": "selected", "optionId": "allow-once" } }
        });
        assert_eq!(
            parse_response(&both),
            Decision::Deny(DenyReason::ClientError)
        );
    }

    #[test]
    fn denial_text_uses_fixed_labels_only() {
        let reasons = [
            DenyReason::Rejected,
            DenyReason::ClientCancelled,
            DenyReason::ClientError,
            DenyReason::InvalidResponse,
            DenyReason::UnknownOption,
            DenyReason::TimedOut,
            DenyReason::Disconnected,
        ];
        let prompt = format!("use {SAMPLE}");
        for reason in reasons {
            let frame = denied_update("sess", &tool(&prompt), reason);
            let text = frame.to_string();
            assert!(!text.contains(SAMPLE), "{text}");
            assert!(!text.contains("rawInput"), "{text}");
            assert_eq!(frame["params"]["update"]["status"], "failed");
            assert!(
                frame["params"]["update"]["content"][0]["content"]["text"]
                    .as_str()
                    .unwrap()
                    .starts_with("permission denied: ")
            );
        }
    }

    #[test]
    fn route_response_consumes_only_the_matching_reply() {
        let (reply, mut answer) = oneshot::channel();
        let mut pending = Some(PendingPermission {
            request_id: json!("r1"),
            reply,
        });
        assert!(!route_response(&mut pending, "not json"));
        assert!(!route_response(
            &mut pending,
            r#"{"jsonrpc":"2.0","id":"other","result":{}}"#
        ));
        assert!(!route_response(
            &mut pending,
            r#"{"jsonrpc":"2.0","id":"r1","method":"session/prompt","params":{}}"#
        ));
        assert!(pending.is_some());
        assert!(answer.try_recv().is_err());
        assert!(route_response(
            &mut pending,
            r#"{"jsonrpc":"2.0","id":"r1","result":{}}"#
        ));
        assert!(pending.is_none());
        assert_eq!(answer.try_recv().unwrap()["id"], "r1");
        assert!(!route_response(
            &mut pending,
            r#"{"jsonrpc":"2.0","id":"r1","result":{}}"#
        ));
    }

    #[tokio::test]
    async fn request_denies_on_timeout_and_on_a_dropped_reply() {
        let gate = CancelGate::new();
        // Hold the request so the reply slot stays open until the timeout.
        let mut held = None;
        let decision = request("s", &tool("x"), Duration::from_millis(20), &gate, |open| {
            held = Some(open);
            true
        })
        .await;
        assert_eq!(decision, Decision::Deny(DenyReason::TimedOut));
        drop(held);

        // The writer side drops the request without answering it.
        let decision = request("s", &tool("x"), Duration::from_secs(5), &gate, |_| true).await;
        assert_eq!(decision, Decision::Deny(DenyReason::Disconnected));

        let decision = request("s", &tool("x"), Duration::from_secs(5), &gate, |_| false).await;
        assert_eq!(decision, Decision::Deny(DenyReason::Disconnected));
    }

    #[tokio::test]
    async fn request_reports_a_cancelled_turn() {
        let gate = CancelGate::new();
        gate.cancel();
        let decision = request("s", &tool("x"), Duration::from_secs(5), &gate, |_| true).await;
        assert_eq!(decision, Decision::Cancelled);

        let gate = CancelGate::new();
        let cancel = gate.clone();
        // Hold the request so only the cancel can end the wait.
        let mut held = None;
        let decision = request("s", &tool("x"), Duration::from_secs(5), &gate, |open| {
            held = Some(open);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                cancel.cancel();
            });
            true
        })
        .await;
        assert_eq!(decision, Decision::Cancelled);
        drop(held);
    }

    #[tokio::test]
    async fn request_allows_only_on_an_explicit_allow_reply() {
        let gate = CancelGate::new();
        let allow = request("s", &tool("x"), Duration::from_secs(5), &gate, |held| {
            let (_, pending) = held.into_parts();
            let line = json!({
                "jsonrpc": "2.0",
                "id": pending.request_id,
                "result": { "outcome": { "outcome": "selected", "optionId": "allow-once" } }
            })
            .to_string();
            let mut slot = Some(pending);
            assert!(route_response(&mut slot, &line));
            true
        })
        .await;
        assert_eq!(allow, Decision::Allow);
    }

    #[test]
    fn redact_masks_known_prefixes_values_after_secret_names_and_long_mixed_runs() {
        for secret in [
            SAMPLE,
            "ghp_0123456789abcdefghijklmnopqrstuvwxyz",
            "AKIAIOSFODNN7EXAMPLE",
            "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.c2lnbmF0dXJl",
            "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6",
        ] {
            let out = redact(&format!("run it with {secret} please"));
            assert!(!out.contains(secret), "{out}");
            assert!(out.contains(REDACTED), "{out}");
            assert!(out.starts_with("run it with "));
            assert!(out.ends_with(" please"));
        }
        for (text, secret) in [
            ("password=hunter2-sample", "hunter2-sample"),
            ("export API_KEY=abc123", "abc123"),
            ("token: zz9-plain", "zz9-plain"),
            (r#"{"client_secret": "s3cr3t-v"}"#, "s3cr3t-v"),
            ("Authorization: Bearer opaque-value", "opaque-value"),
            ("Authorization: Basic dXNlcjpwYXNz", "dXNlcjpwYXNz"),
        ] {
            let out = redact(text);
            assert!(!out.contains(secret), "{out}");
            assert!(out.contains(REDACTED), "{out}");
        }
    }

    #[test]
    fn redact_leaves_ordinary_text_alone() {
        for text in [
            "fixture-echo: line one",
            "read /usr/local/lib/python3.11/site-packages/pkg/mod.py",
            "the quick brown fox jumps over the lazy dog",
            "max_tokens=100 and a budget",
            "回声 line two \"quoted\"",
            "",
        ] {
            assert_eq!(redact(text), text);
        }
    }

    #[test]
    fn redact_keeps_multibyte_text_intact() {
        assert_eq!(redact("回声 — ok"), "回声 — ok");
        assert_eq!(
            redact("密码 password=hunter2 回声"),
            "密码 password=[redacted] 回声"
        );
    }
}
