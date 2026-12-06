//! Live events from the `stream-json` output shared by the Cursor CLI and the
//! Grok Build CLI.
//!
//! Both CLIs print one JSON object per line with the same envelope family:
//!
//! ```text
//! {"type":"system","subtype":"init","session_id":"...","model":"..."}
//! {"type":"user","message":{...}}
//! {"type":"thinking","subtype":"delta","text":"..."}
//! {"type":"thinking","subtype":"completed"}
//! {"type":"assistant","message":{"content":[{"type":"text","text":"..."}]}}
//! {"type":"tool_call","subtype":"started","tool_call":{...}}
//! {"type":"tool_call","subtype":"completed","tool_call":{...,"result":{...}}}
//! {"type":"result","subtype":"success","is_error":false,"result":"...","session_id":"...","usage":{...}}
//! ```
//!
//! The tool payload differs. Cursor nests the call under a key such as
//! `readToolCall` with `args`; Grok Build uses `function` with `name` and a
//! JSON-string `arguments`. In both, the completed call carries `result` with
//! either a `success` or an `error` member.
//!
//! These fixtures were taken from real CLI runs (Cursor Agent and Grok Build
//! 1.0.97, December 2026). Without `--stream-partial-output`, Cursor prints
//! each assistant segment once, so every `assistant` text block is a delta of
//! the final answer; partial-output mode repeats segments and is not used.
//!
//! Tool results never carry the tool's output. A successful result is
//! summarized as `ok`, and a failure as a bounded error message, because the
//! output of a file read can be large or sensitive.

use std::collections::{HashMap, VecDeque};

use serde_json::Value;
use vyane_core::run::Usage;
use vyane_core::traits::HarnessStreamEvent;

/// Longest summary carried on a tool event, in characters.
const SUMMARY_LIMIT: usize = 200;

/// Most tool-call ids remembered for one live stream.
///
/// Each entry stores one id and one tool name. Dropping the oldest id keeps a
/// long run from retaining every call until the process exits.
pub(crate) const TOOL_NAME_INDEX_LIMIT: usize = 1024;

/// Convert one stdout line into live events. Lines that are not JSON or not
/// a known event produce nothing.
pub(crate) fn parse_line(line: &str) -> Vec<HarnessStreamEvent> {
    let Ok(event) = serde_json::from_str::<Value>(line) else {
        return Vec::new();
    };
    let kind = event.get("type").and_then(Value::as_str);
    let subtype = event.get("subtype").and_then(Value::as_str);
    match (kind, subtype) {
        (Some("thinking"), Some("delta")) => event
            .get("text")
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
            .map(|text| vec![HarnessStreamEvent::ReasoningDelta(text.to_string())])
            .unwrap_or_default(),
        (Some("assistant"), _) => event
            .pointer("/message/content")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|block| block.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|block| block.get("text").and_then(Value::as_str))
            .filter(|text| !text.is_empty())
            .map(|text| HarnessStreamEvent::Delta(text.to_string()))
            .collect(),
        (Some("tool_call"), Some("started")) => event
            .get("tool_call")
            .and_then(tool_call)
            .map(|call| {
                vec![HarnessStreamEvent::ToolUse {
                    name: call.name,
                    summary: call.args_summary,
                }]
            })
            .unwrap_or_default(),
        (Some("tool_call"), Some("completed")) => event
            .get("tool_call")
            .and_then(tool_call)
            .map(|call| {
                let (summary, is_error) = match call.result {
                    Some(result) => result_summary(result),
                    None => (String::new(), false),
                };
                vec![HarnessStreamEvent::ToolResult {
                    name: call.name,
                    summary,
                    is_error,
                }]
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// The last `type: "result"` line of a captured stdout, as text, so the
/// adapter's one-round parser can read it.
pub(crate) fn last_result_line(stdout: &str) -> Option<&str> {
    stdout.lines().rev().map(str::trim).find(|line| {
        line.starts_with('{')
            && serde_json::from_str::<Value>(line)
                .ok()
                .and_then(|value| value.get("type").and_then(Value::as_str).map(str::to_owned))
                .as_deref()
                == Some("result")
    })
}

/// Token usage from a stream `result` line (`inputTokens`, `outputTokens`,
/// `reasoningTokens`, `cacheReadTokens`). Counts are stored as reported;
/// cache reads are not added into the input count. `None` when the object
/// is absent or has neither input nor output count.
pub(crate) fn result_usage(result_line: &str) -> Option<Usage> {
    let value: Value = serde_json::from_str(result_line).ok()?;
    let usage = value.get("usage")?.as_object()?;
    let count = |key: &str| usage.get(key).and_then(Value::as_u64);
    let input = count("inputTokens");
    let output = count("outputTokens");
    if input.is_none() && output.is_none() {
        return None;
    }
    Some(Usage {
        input_tokens: input.unwrap_or(0),
        output_tokens: output.unwrap_or(0),
        reasoning_tokens: count("reasoningTokens"),
        cached_input_tokens: count("cacheReadTokens"),
    })
}

struct ToolCall<'a> {
    name: String,
    args_summary: String,
    result: Option<&'a Value>,
}

fn tool_call(call: &Value) -> Option<ToolCall<'_>> {
    // Grok Build: {"function":{"name","arguments","result"?}}
    if let Some(function) = call.get("function") {
        let name = function.get("name").and_then(Value::as_str)?.to_string();
        let args_summary = bounded(&match function.get("arguments") {
            Some(Value::String(text)) => text.clone(),
            Some(other) => other.to_string(),
            None => String::new(),
        });
        return Some(ToolCall {
            name,
            args_summary,
            result: function.get("result"),
        });
    }
    // Cursor: {"readToolCall":{"args","result"?}, ...}
    let object = call.as_object()?;
    let (key, inner) = object
        .iter()
        .find(|(key, value)| key.ends_with("ToolCall") && value.is_object())?;
    let name = key.trim_end_matches("ToolCall");
    let name = if name.is_empty() { key.as_str() } else { name };
    Some(ToolCall {
        name: name.to_string(),
        args_summary: inner
            .get("args")
            .map(|args| bounded(&args.to_string()))
            .unwrap_or_default(),
        result: inner.get("result"),
    })
}

fn result_summary(result: &Value) -> (String, bool) {
    match result.get("error") {
        Some(error) => {
            let message = error
                .get("errorMessage")
                .or_else(|| error.get("error"))
                .or_else(|| error.get("message"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| "error".to_string());
            (bounded(&message.replace('\n', " ")), true)
        }
        None => ("ok".to_string(), false),
    }
}

fn bounded(text: &str) -> String {
    if text.chars().count() <= SUMMARY_LIMIT {
        return text.to_string();
    }
    let head: String = text.chars().take(SUMMARY_LIMIT).collect();
    format!("{head}...")
}

/// One-line summary of a tool outcome, capped at [`SUMMARY_LIMIT`] characters.
///
/// Newlines become spaces. A value that is empty after that flattening
/// returns an empty string so the caller can drop the event.
#[must_use]
pub(crate) fn bounded_outcome_summary(text: &str) -> String {
    let flat = text.replace('\n', " ");
    let flat = flat.trim();
    if flat.is_empty() {
        return String::new();
    }
    bounded(flat)
}

/// Thinking text from a stream object, or `None` when nothing readable remains.
///
/// Direct `thinking`, `reasoning`, and `text` fields win. A `summary` string
/// or array is used only when those fields are empty. Whitespace-only text
/// is discarded. A `signature` is never treated as thinking text.
#[must_use]
pub(crate) fn reasoning_delta(value: &Value) -> Option<HarnessStreamEvent> {
    reasoning_text(value).map(HarnessStreamEvent::ReasoningDelta)
}

/// Tool-result event from a stream object, or `None` when it has no summary.
///
/// `name_override` is the tool name already used for the matching tool-use
/// event. Without it, the name comes from `name`, `tool`, `tool_name`,
/// `tool_use_id`, or `call_id`. The summary is [`bounded_outcome_summary`].
#[must_use]
pub(crate) fn tool_result_event(
    value: &Value,
    name_override: Option<&str>,
) -> Option<HarnessStreamEvent> {
    let summary = tool_result_summary_text(value)?;
    let summary = bounded_outcome_summary(&summary);
    if summary.is_empty() {
        return None;
    }
    let name = name_override
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| tool_result_name(value));
    Some(HarnessStreamEvent::ToolResult {
        name,
        summary,
        is_error: tool_result_is_error(value),
    })
}

/// Bounded `call id -> tool name` memory for one streaming run.
///
/// Insertion order is FIFO. Remembering an id that is already present updates
/// the name and does not grow the index. Empty or whitespace-only ids and
/// names are ignored. Past [`TOOL_NAME_INDEX_LIMIT`], the oldest id is removed
/// before the new one is stored. If the index cannot shrink, the new id is
/// skipped instead of panicking.
#[derive(Debug, Default)]
pub(crate) struct ToolNameIndex {
    order: VecDeque<String>,
    names: HashMap<String, String>,
}

impl ToolNameIndex {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn remember(&mut self, id: &str, name: &str) {
        if id.trim().is_empty() || name.trim().is_empty() {
            return;
        }
        if let Some(existing) = self.names.get_mut(id) {
            if existing != name {
                *existing = name.to_string();
            }
            return;
        }
        while self.names.len() >= TOOL_NAME_INDEX_LIMIT {
            let Some(oldest) = self.order.pop_front() else {
                return;
            };
            self.names.remove(&oldest);
        }
        if self.names.len() >= TOOL_NAME_INDEX_LIMIT {
            return;
        }
        self.order.push_back(id.to_string());
        self.names.insert(id.to_string(), name.to_string());
    }

    #[must_use]
    pub(crate) fn get(&self, id: &str) -> Option<&str> {
        self.names.get(id).map(String::as_str)
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.names.len()
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.names.is_empty()
    }
}

/// Tool-result event, preferring a recorded tool name when the caller has no
/// explicit name and this object cites a known call id.
///
/// Claude results correlate on `tool_use_id`. Codex function-call output
/// correlates on `call_id`. An explicit name, such as `exec_command`, stays as
/// given. An unknown id falls through to [`tool_result_event`], which uses
/// that id when the object has no tool name of its own.
#[must_use]
pub(crate) fn tool_result_event_named(
    value: &Value,
    explicit: Option<&str>,
    names: &ToolNameIndex,
) -> Option<HarnessStreamEvent> {
    let resolved = explicit
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .or_else(|| {
            first_nonempty_str(value, &["tool_use_id", "call_id"])
                .and_then(|id| names.get(id))
                .map(str::to_string)
        });
    tool_result_event(value, resolved.as_deref())
}

fn reasoning_text(value: &Value) -> Option<String> {
    if let Some(text) = first_nonempty_str(value, &["thinking", "reasoning", "text"]) {
        return Some(text.to_string());
    }
    match value.get("summary") {
        Some(Value::String(text)) if !text.trim().is_empty() => Some(text.clone()),
        Some(Value::Array(parts)) => {
            let joined = parts
                .iter()
                .filter_map(|part| {
                    part.as_str()
                        .filter(|text| !text.trim().is_empty())
                        .map(str::to_string)
                        .or_else(|| {
                            part.get("text")
                                .and_then(Value::as_str)
                                .filter(|text| !text.trim().is_empty())
                                .map(str::to_string)
                        })
                })
                .collect::<Vec<_>>()
                .join("");
            if joined.trim().is_empty() {
                None
            } else {
                Some(joined)
            }
        }
        _ => None,
    }
}

fn tool_result_name(value: &Value) -> String {
    first_nonempty_str(
        value,
        &["name", "tool", "tool_name", "tool_use_id", "call_id"],
    )
    .unwrap_or("unknown")
    .to_string()
}

fn tool_result_is_error(value: &Value) -> bool {
    if let Some(flag) = value.get("is_error").and_then(Value::as_bool) {
        return flag;
    }
    if value
        .get("error")
        .is_some_and(|error| !matches!(error, Value::Null | Value::Bool(false)))
    {
        return true;
    }
    if value
        .get("status")
        .and_then(Value::as_str)
        .is_some_and(|status| matches!(status, "failed" | "error" | "incomplete"))
    {
        return true;
    }
    value
        .get("exit_code")
        .and_then(Value::as_i64)
        .is_some_and(|code| code != 0)
        || value
            .get("exit_code")
            .and_then(Value::as_u64)
            .is_some_and(|code| code != 0)
}

fn tool_result_summary_text(value: &Value) -> Option<String> {
    for key in [
        "content",
        "output",
        "result",
        "aggregated_output",
        "stdout",
        "stderr",
    ] {
        let Some(piece) = value.get(key) else {
            continue;
        };
        if let Some(rendered) = render_result_piece(piece)
            && !rendered.trim().is_empty()
        {
            return Some(rendered);
        }
    }
    error_message(value.get("error")?)
}

fn error_message(error: &Value) -> Option<String> {
    match error {
        Value::String(text) if !text.trim().is_empty() => Some(text.clone()),
        Value::Object(_) => {
            first_nonempty_str(error, &["message", "errorMessage", "error"]).map(str::to_string)
        }
        _ => None,
    }
}

fn render_result_piece(value: &Value) -> Option<String> {
    match value {
        Value::Null | Value::Bool(_) => None,
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        Value::Array(items) => render_result_array(items),
        Value::Object(map) if map.is_empty() => None,
        Value::Object(_) => {
            if let Some(text) = first_nonempty_str(value, &["text", "message", "errorMessage"]) {
                return Some(text.to_string());
            }
            if let Some(Value::Array(items)) = value.get("content")
                && let Some(rendered) = render_result_array(items)
            {
                return Some(rendered);
            }
            Some(value.to_string())
        }
    }
}

fn render_result_array(items: &[Value]) -> Option<String> {
    if items.is_empty() {
        return None;
    }
    let mut texts = Vec::new();
    let mut saw_text = false;
    for item in items {
        if let Some(text) = item.as_str() {
            saw_text = true;
            if !text.trim().is_empty() {
                texts.push(text.trim());
            }
            continue;
        }
        if let Some(text) = item.get("text").and_then(Value::as_str) {
            saw_text = true;
            if !text.trim().is_empty() {
                texts.push(text.trim());
            }
        }
    }
    if !saw_text {
        return Some(Value::Array(items.to_vec()).to_string());
    }
    if texts.is_empty() {
        None
    } else {
        Some(texts.join(" "))
    }
}

fn first_nonempty_str<'a>(value: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|key| {
        value
            .get(*key)
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty())
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    // Shapes below are trimmed from real runs; paths and ids are replaced.
    const CURSOR: &str = r#"{"type":"system","subtype":"init","apiKeySource":"login","cwd":"/work","session_id":"6d3e16b9-8745-4b30-8f33-a676c1ae1dde","model":"m","permissionMode":"default"}
{"type":"user","message":{"role":"user","content":[{"type":"text","text":"Read note.txt"}]},"session_id":"6d3e16b9-8745-4b30-8f33-a676c1ae1dde"}
{"type":"thinking","subtype":"delta","text":"The user","session_id":"6d3e16b9-8745-4b30-8f33-a676c1ae1dde","timestamp_ms":1}
{"type":"thinking","subtype":"completed","session_id":"6d3e16b9-8745-4b30-8f33-a676c1ae1dde","timestamp_ms":2}
{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"I'll read it."}]},"session_id":"6d3e16b9-8745-4b30-8f33-a676c1ae1dde","model_call_id":"x-0","timestamp_ms":3}
{"type":"tool_call","subtype":"started","call_id":"c1","tool_call":{"readToolCall":{"args":{"path":"/work/note.txt"}},"hookAdditionalContexts":[],"toolCallId":"c1","startedAtMs":"4"},"session_id":"6d3e16b9-8745-4b30-8f33-a676c1ae1dde"}
{"type":"tool_call","subtype":"completed","call_id":"c1","tool_call":{"readToolCall":{"args":{"path":"/work/note.txt"},"result":{"error":{"errorMessage":"Hook blocked with message: denied\nby policy"}}},"toolCallId":"c1"},"session_id":"6d3e16b9-8745-4b30-8f33-a676c1ae1dde"}
{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"It was blocked."}]},"session_id":"6d3e16b9-8745-4b30-8f33-a676c1ae1dde"}
{"type":"result","subtype":"success","duration_ms":27134,"duration_api_ms":27134,"is_error":false,"result":"I'll read it.It was blocked.","session_id":"6d3e16b9-8745-4b30-8f33-a676c1ae1dde","request_id":"r","usage":{"inputTokens":17331,"outputTokens":939,"cacheReadTokens":47616,"cacheWriteTokens":0,"reasoningTokens":813}}"#;

    const GROK: &str = r#"{"type":"system","subtype":"init","apiKeySource":"login","cwd":"/work","session_id":"01a23164-eb62-78b2-82c8-4d224312fcd9","model":"grok","permissionMode":"default"}
{"type":"thinking","subtype":"delta","text":"I will read note.txt","session_id":"s","timestamp_ms":1}
{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"Reading."}]},"session_id":"s","timestamp_ms":2}
{"type":"tool_call","subtype":"started","call_id":"c","tool_call":{"function":{"name":"read_file","arguments":"{\"target_file\":\"/work/note.txt\"}"},"startedAtMs":"3"},"session_id":"s"}
{"type":"tool_call","subtype":"completed","call_id":"c","tool_call":{"function":{"name":"read_file","arguments":"{\"target_file\":\"/work/note.txt\"}","result":{"success":{"type":"ReadFile","FileContent":{"content":"1→the secret word is pineapple\n"}}}}},"session_id":"s"}
{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"pineapple"}]},"session_id":"s"}
{"type":"result","subtype":"success","duration_ms":19898,"is_error":false,"result":"Reading.pineapple","session_id":"01a23164-eb62-78b2-82c8-4d224312fcd9","usage":{"inputTokens":23984,"outputTokens":138,"cacheReadTokens":27136,"cacheWriteTokens":0,"reasoningTokens":53}}"#;

    fn all_events(stdout: &str) -> Vec<HarnessStreamEvent> {
        stdout.lines().flat_map(parse_line).collect()
    }

    #[test]
    fn cursor_stream_maps_thinking_text_and_tool_calls() {
        let events = all_events(CURSOR);
        assert_eq!(events.len(), 5, "{events:?}");
        assert!(matches!(&events[0], HarnessStreamEvent::ReasoningDelta(t) if t == "The user"));
        assert!(matches!(&events[1], HarnessStreamEvent::Delta(t) if t == "I'll read it."));
        assert!(matches!(
            &events[2],
            HarnessStreamEvent::ToolUse { name, summary }
                if name == "read" && summary == r#"{"path":"/work/note.txt"}"#
        ));
        assert!(matches!(
            &events[3],
            HarnessStreamEvent::ToolResult { name, summary, is_error: true }
                if name == "read" && summary == "Hook blocked with message: denied by policy"
        ));
        assert!(matches!(&events[4], HarnessStreamEvent::Delta(t) if t == "It was blocked."));
    }

    #[test]
    fn grok_stream_maps_function_calls_and_hides_tool_output() {
        let events = all_events(GROK);
        assert_eq!(events.len(), 5, "{events:?}");
        assert!(matches!(
            &events[2],
            HarnessStreamEvent::ToolUse { name, summary }
                if name == "read_file" && summary == r#"{"target_file":"/work/note.txt"}"#
        ));
        match &events[3] {
            HarnessStreamEvent::ToolResult {
                name,
                summary,
                is_error,
            } => {
                assert_eq!(name, "read_file");
                assert_eq!(summary, "ok");
                assert!(!is_error);
            }
            other => panic!("expected tool result, got {other:?}"),
        }
        assert!(
            !format!("{events:?}").contains("pineapple\\n"),
            "tool output must not be copied into events"
        );
    }

    #[test]
    fn final_result_line_and_usage_are_read_from_the_stream() {
        let line = last_result_line(CURSOR).unwrap();
        assert!(line.contains(r#""type":"result""#));
        let usage = result_usage(line).unwrap();
        assert_eq!(usage.input_tokens, 17331);
        assert_eq!(usage.output_tokens, 939);
        assert_eq!(usage.reasoning_tokens, Some(813));
        assert_eq!(usage.cached_input_tokens, Some(47616));
        assert!(last_result_line("not json\n{\"type\":\"assistant\"}").is_none());
        assert!(result_usage(r#"{"type":"result","usage":{}}"#).is_none());
    }

    #[test]
    fn long_arguments_are_bounded_and_noise_is_ignored() {
        let long = "x".repeat(500);
        let line = format!(
            r#"{{"type":"tool_call","subtype":"started","tool_call":{{"function":{{"name":"shell","arguments":"{long}"}}}}}}"#
        );
        match &parse_line(&line)[..] {
            [HarnessStreamEvent::ToolUse { summary, .. }] => {
                assert_eq!(summary.chars().count(), SUMMARY_LIMIT + 3);
            }
            other => panic!("unexpected {other:?}"),
        }
        assert!(parse_line("warning: not json").is_empty());
        assert!(parse_line(r#"{"type":"thinking","subtype":"completed"}"#).is_empty());
        assert!(
            parse_line(r#"{"type":"user","message":{"content":[{"type":"text","text":"x"}]}}"#)
                .is_empty()
        );
    }

    #[test]
    fn tool_name_index_updates_in_place_and_evicts_the_oldest_without_panic() {
        let mut index = ToolNameIndex::new();
        assert!(index.is_empty());
        index.remember("  ", "Bash");
        index.remember("id-blank", "   ");
        assert!(index.is_empty());

        for i in 0..TOOL_NAME_INDEX_LIMIT {
            index.remember(&format!("id-{i}"), "Bash");
        }
        assert_eq!(index.len(), TOOL_NAME_INDEX_LIMIT);
        index.remember("id-0", "read_file");
        assert_eq!(index.len(), TOOL_NAME_INDEX_LIMIT);
        assert_eq!(index.get("id-0"), Some("read_file"));
        assert_eq!(index.get("id-1"), Some("Bash"));

        index.remember("id-new", "Bash");
        assert_eq!(index.len(), TOOL_NAME_INDEX_LIMIT);
        assert!(index.get("id-0").is_none());
        assert_eq!(index.get("id-1"), Some("Bash"));
        assert_eq!(index.get("id-new"), Some("Bash"));

        for i in 0..8 {
            index.remember(&format!("extra-{i}"), &format!("tool-{i}"));
        }
        assert_eq!(index.len(), TOOL_NAME_INDEX_LIMIT);
        assert_eq!(index.get("extra-7"), Some("tool-7"));
    }

    #[test]
    fn named_tool_result_prefers_a_recorded_name_and_otherwise_keeps_the_id() {
        let mut names = ToolNameIndex::new();
        names.remember("toolu_01", "Bash");
        names.remember("call_1", "read_file");

        let known = serde_json::json!({
            "type": "tool_result",
            "tool_use_id": "toolu_01",
            "name": "toolu_01",
            "content": "ok"
        });
        match tool_result_event_named(&known, None, &names) {
            Some(HarnessStreamEvent::ToolResult {
                name,
                summary,
                is_error,
            }) => {
                assert_eq!(name, "Bash");
                assert_eq!(summary, "ok");
                assert!(!is_error);
            }
            other => panic!("expected recorded name, got {other:?}"),
        }

        let explicit = serde_json::json!({
            "type": "tool_result",
            "call_id": "call_1",
            "output": "kept"
        });
        match tool_result_event_named(&explicit, Some("exec_command"), &names) {
            Some(HarnessStreamEvent::ToolResult { name, .. }) => {
                assert_eq!(name, "exec_command");
            }
            other => panic!("expected explicit name, got {other:?}"),
        }

        let unknown = serde_json::json!({
            "type": "function_call_output",
            "call_id": "call_missing",
            "output": "nope"
        });
        match tool_result_event_named(&unknown, None, &names) {
            Some(HarnessStreamEvent::ToolResult {
                name,
                summary,
                is_error,
            }) => {
                assert_eq!(name, "call_missing");
                assert_eq!(summary, "nope");
                assert!(!is_error);
            }
            other => panic!("expected id fallback, got {other:?}"),
        }
    }
}
