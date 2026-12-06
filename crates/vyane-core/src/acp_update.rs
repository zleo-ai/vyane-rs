//! Project harness stream events onto Agent Client Protocol `session/update`
//! notifications.
//!
//! The projection is pure. It does not read configuration, open a session,
//! spawn a process, or send bytes. Text copied out of an event is limited to
//! a fixed UTF-8 byte cap per field, and every cut is on a character
//! boundary. Answer deltas are the one exception: they are copied whole, so
//! the client can rebuild the exact answer.

use serde_json::{Value, json};

use crate::{HarnessStreamEvent, PlanEntry};

/// UTF-8 byte cap for a tool name copied into a `tool_call` update.
pub const MAX_TOOL_NAME_BYTES: usize = 128;

/// UTF-8 byte cap for a tool summary copied into a `tool_call` update.
pub const MAX_TOOL_SUMMARY_BYTES: usize = 1024;

/// UTF-8 byte cap for a tool result copied into a `tool_call_update`.
pub const MAX_TOOL_OUTPUT_BYTES: usize = 2048;

/// UTF-8 byte cap for one reasoning fragment copied into an
/// `agent_thought_chunk` update.
pub const MAX_THOUGHT_BYTES: usize = 8192;

/// Most plan entries copied into one `plan` update. Later entries are dropped.
pub const MAX_PLAN_ENTRIES: usize = 64;

/// UTF-8 byte cap for the content of one plan entry.
pub const MAX_PLAN_ENTRY_BYTES: usize = 512;

const JSONRPC_VERSION: &str = "2.0";

/// Project one [`HarnessStreamEvent`] into an ACP `session/update` notification.
///
/// `tool_call_id` is written only for [`HarnessStreamEvent::ToolUse`] and
/// [`HarnessStreamEvent::ToolResult`]. The caller supplies it, so repeating the
/// same event and id repeats the same `toolCallId`, and a caller that passes
/// the id of the matching `ToolUse` links the result to that call. Other events
/// ignore it.
///
/// - [`HarnessStreamEvent::Delta`]: an empty delta (`""`) returns `None`. Any
///   other delta becomes an `agent_message_chunk` whose `content` is a text
///   block. The text is copied whole.
/// - [`HarnessStreamEvent::ReasoningDelta`]: an empty fragment returns `None`.
///   Any other fragment becomes an `agent_thought_chunk` text block, limited to
///   [`MAX_THOUGHT_BYTES`].
/// - [`HarnessStreamEvent::ToolUse`]: becomes a `tool_call`. `name` and `title`
///   are the tool name, `kind` is `other`, `status` is `in_progress`, and
///   `rawInput` is the summary string. The name is limited to
///   [`MAX_TOOL_NAME_BYTES`] and the summary to [`MAX_TOOL_SUMMARY_BYTES`].
/// - [`HarnessStreamEvent::ToolResult`]: becomes a `tool_call_update` with
///   `status` `failed` when `is_error` is set and `completed` otherwise. A
///   non-empty summary is copied as one text content block, after values that
///   look like keys or tokens are masked, limited to [`MAX_TOOL_OUTPUT_BYTES`].
/// - [`HarnessStreamEvent::Plan`]: becomes a `plan`. Entry content is trimmed,
///   entries left empty are dropped, content is limited to
///   [`MAX_PLAN_ENTRY_BYTES`], and at most [`MAX_PLAN_ENTRIES`] entries are
///   kept. A plan with no entries left returns `None`.
///
/// A cut never splits a UTF-8 character.
pub fn project_session_update(
    session_id: &str,
    event: &HarnessStreamEvent,
    tool_call_id: &str,
) -> Option<Value> {
    let update = match event {
        HarnessStreamEvent::Delta(text) => {
            if text.is_empty() {
                return None;
            }
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": text }
            })
        }
        HarnessStreamEvent::ReasoningDelta(text) => {
            if text.is_empty() {
                return None;
            }
            json!({
                "sessionUpdate": "agent_thought_chunk",
                "content": {
                    "type": "text",
                    "text": truncate_utf8(text, MAX_THOUGHT_BYTES),
                }
            })
        }
        HarnessStreamEvent::ToolUse { name, summary } => {
            let name = truncate_utf8(name, MAX_TOOL_NAME_BYTES);
            let summary = truncate_utf8(summary, MAX_TOOL_SUMMARY_BYTES);
            json!({
                "sessionUpdate": "tool_call",
                "toolCallId": tool_call_id,
                "title": name,
                "name": name,
                "kind": "other",
                "status": "in_progress",
                "rawInput": summary,
            })
        }
        HarnessStreamEvent::ToolResult {
            summary, is_error, ..
        } => {
            let status = if *is_error { "failed" } else { "completed" };
            let mut update = json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": tool_call_id,
                "status": status,
            });
            // Mask before the cut, so a key split by the cap is still masked.
            let output = redact(summary);
            let output = truncate_utf8(&output, MAX_TOOL_OUTPUT_BYTES);
            if !output.is_empty() {
                update["content"] = json!([{
                    "type": "content",
                    "content": { "type": "text", "text": output }
                }]);
            }
            update
        }
        HarnessStreamEvent::Plan { entries } => {
            let entries = plan_entries(entries);
            if entries.is_empty() {
                return None;
            }
            json!({
                "sessionUpdate": "plan",
                "entries": entries,
            })
        }
    };
    Some(notification(session_id, update))
}

fn notification(session_id: &str, update: Value) -> Value {
    json!({
        "jsonrpc": JSONRPC_VERSION,
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": update,
        }
    })
}

fn plan_entries(entries: &[PlanEntry]) -> Vec<Value> {
    entries
        .iter()
        .filter_map(|entry| {
            let content = truncate_utf8(entry.content.trim(), MAX_PLAN_ENTRY_BYTES);
            if content.is_empty() {
                return None;
            }
            Some(json!({
                "content": content,
                "priority": entry.priority.as_str(),
                "status": entry.status.as_str(),
            }))
        })
        .take(MAX_PLAN_ENTRIES)
        .collect()
}

/// Longest prefix of `text` whose UTF-8 length is at most `max_bytes`.
///
/// `str::is_char_boundary` walks back from the cap, so a multi-byte character
/// that would be split is left out entirely. The index passed to the slice is
/// always a character boundary.
fn truncate_utf8(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

const REDACTED: &str = "[redacted]";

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
fn redact(text: &str) -> String {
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
            // Keep the name and mask what follows it. `Authorization: Bearer x`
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
mod tests {
    use super::*;

    #[test]
    fn redact_masks_keys_and_keeps_ordinary_text() {
        let sample = "sk-live-4f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c";
        let out = redact(&format!("ran with {sample} ok"));
        assert_eq!(out, "ran with [redacted] ok");
        assert_eq!(redact("token: zz9-plain"), "token: [redacted]");
        assert_eq!(
            redact("密码 password=hunter2 回声"),
            "密码 password=[redacted] 回声"
        );
        for text in ["exit 0", "read src/lib.rs", "回声 line two", ""] {
            assert_eq!(redact(text), text);
        }
    }

    #[test]
    fn truncate_utf8_never_splits_a_character() {
        assert_eq!(truncate_utf8("你好", 4), "你");
        assert_eq!(truncate_utf8("你好", 2), "");
        assert_eq!(truncate_utf8("ab", 8), "ab");
    }
}
