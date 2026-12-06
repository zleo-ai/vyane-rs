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

use serde_json::Value;
use vyane_core::run::Usage;
use vyane_core::traits::HarnessStreamEvent;

/// Longest summary carried on a tool event, in characters.
const SUMMARY_LIMIT: usize = 200;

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
}
