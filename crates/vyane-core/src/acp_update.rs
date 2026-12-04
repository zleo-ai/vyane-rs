//! Project harness stream events onto Agent Client Protocol `session/update`
//! notifications.
//!
//! The projection is pure. It does not read configuration, open a session,
//! spawn a process, or send bytes. Tool names and summaries are copied into
//! the notification only up to a fixed UTF-8 byte cap, and the cut is always
//! on a character boundary.

use serde_json::{Value, json};

use crate::HarnessStreamEvent;

/// UTF-8 byte cap for a tool name copied into a `tool_call` update.
pub const MAX_TOOL_NAME_BYTES: usize = 128;

/// UTF-8 byte cap for a tool summary copied into a `tool_call` update.
pub const MAX_TOOL_SUMMARY_BYTES: usize = 1024;

const JSONRPC_VERSION: &str = "2.0";

/// Project one [`HarnessStreamEvent`] into an ACP `session/update` notification.
///
/// `tool_call_id` is written only for [`HarnessStreamEvent::ToolUse`]. The
/// caller supplies it, so repeating the same event and id repeats the same
/// `toolCallId`. [`HarnessStreamEvent::Delta`] ignores `tool_call_id`.
///
/// An empty delta (`""`) returns `None`. Any other delta becomes an
/// `agent_message_chunk` whose `content` is a text block. A tool event becomes
/// a `tool_call`: `name` and `title` are the tool name, `kind` is `other`,
/// `status` is `in_progress`, and `rawInput` is the summary string. The name
/// is limited to [`MAX_TOOL_NAME_BYTES`] and the summary to
/// [`MAX_TOOL_SUMMARY_BYTES`]. A cut never splits a UTF-8 character.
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
