//! Newline-delimited JSON events for `vyane dispatch --events ndjson`.
//!
//! Each event is one JSON object on its own stdout line. Every object carries
//! `schema` (the version token below) and `type`. The stream for one
//! invocation is:
//!
//! 1. exactly one `start` once the run has an id, or no `start` when the
//!    invocation is rejected before a run exists;
//! 2. zero or more `text_delta`, `reasoning_delta`, `tool_use` and
//!    `tool_result` events
//!    while the target runs (only on the streaming path);
//! 3. at most one `usage` event when the run reported token usage;
//! 4. exactly one terminal event: `result` when a run record exists (any
//!    status), or `error` when no run record exists.
//!
//! Consumers must ignore unknown `type` values and unknown fields. Removing or
//! renaming a field, or changing its meaning, requires a new schema version.

use std::io::Write as _;

use serde::Serialize;
use vyane_core::{AdapterTransport, Sandbox, Target, Usage};
use vyane_kernel::{DispatchOutcome, DispatchPersistence, StreamDispatchEvent};

/// Version token carried by every event line.
pub(crate) const DISPATCH_EVENTS_SCHEMA: &str = "vyane-dispatch-events.v1";

#[derive(Serialize)]
struct Envelope<'a, T: Serialize> {
    schema: &'static str,
    #[serde(rename = "type")]
    kind: &'a str,
    #[serde(flatten)]
    body: T,
}

/// Write one event as one line and flush, so a reader sees it immediately.
/// A closed stdout (the consumer went away) is ignored: the run still
/// finishes and is recorded in the ledger.
fn emit<T: Serialize>(kind: &str, body: T) {
    let envelope = Envelope {
        schema: DISPATCH_EVENTS_SCHEMA,
        kind,
        body,
    };
    let Ok(line) = serde_json::to_string(&envelope) else {
        return;
    };
    let stdout = std::io::stdout();
    let mut handle = stdout.lock();
    let _ = writeln!(handle, "{line}");
    let _ = handle.flush();
}

#[derive(Serialize)]
struct StartBody<'a> {
    run_id: &'a str,
    target: &'a Target,
    transport: AdapterTransport,
    sandbox: Sandbox,
    /// Number of targets in the failover chain; 1 means no failover.
    chain_length: usize,
    /// Native session handle the caller asked to resume, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    resume: Option<&'a str>,
}

pub(crate) struct StartEvent<'a> {
    pub run_id: &'a str,
    pub first: &'a vyane_core::BoundTarget,
    pub sandbox: Sandbox,
    pub chain_length: usize,
    pub resume: Option<&'a str>,
}

pub(crate) fn emit_start(start: StartEvent<'_>) {
    emit(
        "start",
        StartBody {
            run_id: start.run_id,
            target: &start.first.target,
            transport: start.first.transport,
            sandbox: start.sandbox,
            chain_length: start.chain_length,
            resume: start.resume,
        },
    );
}

#[derive(Serialize)]
struct TextBody<'a> {
    text: &'a str,
}

#[derive(Serialize)]
struct ToolUseBody<'a> {
    name: &'a str,
    summary: &'a str,
}

pub(crate) fn emit_stream_event(event: &StreamDispatchEvent) {
    match event {
        StreamDispatchEvent::Delta(text) => emit("text_delta", TextBody { text }),
        StreamDispatchEvent::ReasoningDelta(text) => emit("reasoning_delta", TextBody { text }),
        StreamDispatchEvent::ToolUse { name, summary } => {
            emit("tool_use", ToolUseBody { name, summary });
        }
        StreamDispatchEvent::ToolResult {
            name,
            summary,
            is_error,
        } => emit(
            "tool_result",
            ToolResultBody {
                name,
                summary,
                is_error: *is_error,
            },
        ),
    }
}

#[derive(Serialize)]
struct ToolResultBody<'a> {
    name: &'a str,
    summary: &'a str,
    is_error: bool,
}

#[derive(Serialize)]
struct ResultBody<'a> {
    run_id: &'a str,
    status: vyane_core::RunStatus,
    target: &'a Target,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    usage: Option<&'a Usage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cost_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a str>,
    attempts: usize,
    duration_ms: i64,
    persistence: DispatchPersistence,
    /// Native harness session id to pass back with `--resume`.
    #[serde(skip_serializing_if = "Option::is_none")]
    native_session_id: Option<&'a str>,
}

/// Emit the optional `usage` event followed by the terminal `result` event.
pub(crate) fn emit_outcome(outcome: &DispatchOutcome) {
    let record = &outcome.record;
    if let Some(usage) = record.usage.as_ref() {
        emit("usage", usage);
    }
    emit(
        "result",
        ResultBody {
            run_id: &record.run_id,
            status: record.status,
            target: &record.target,
            output: outcome.output.as_deref(),
            usage: record.usage.as_ref(),
            cost_usd: record.cost_usd,
            error: record.error.as_deref(),
            attempts: record.attempts.len(),
            duration_ms: (record.finished_at - record.started_at).num_milliseconds(),
            persistence: outcome.persistence,
            native_session_id: outcome.native_session_id.as_deref(),
        },
    );
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    message: &'a str,
    /// Process exit status that follows this event.
    exit_code: u8,
}

/// Emit the terminal `error` event for a failure that left no run record.
pub(crate) fn emit_error(message: &str, exit_code: u8) {
    emit("error", ErrorBody { message, exit_code });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_flattens_body_after_schema_and_type() {
        let envelope = Envelope {
            schema: DISPATCH_EVENTS_SCHEMA,
            kind: "text_delta",
            body: TextBody { text: "hi" },
        };
        let line = serde_json::to_string(&envelope).expect("serialize");
        assert_eq!(
            line,
            r#"{"schema":"vyane-dispatch-events.v1","type":"text_delta","text":"hi"}"#
        );
    }

    #[test]
    fn error_body_carries_exit_code() {
        let envelope = Envelope {
            schema: DISPATCH_EVENTS_SCHEMA,
            kind: "error",
            body: ErrorBody {
                message: "bad target",
                exit_code: 2,
            },
        };
        let value: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&envelope).expect("serialize"))
                .expect("json");
        assert_eq!(value["type"], "error");
        assert_eq!(value["exit_code"], 2);
        assert_eq!(value["message"], "bad target");
    }
}
