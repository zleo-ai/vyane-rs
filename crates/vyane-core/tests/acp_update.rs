//! Projection of harness stream events onto ACP `session/update` notifications.
//!
//! The byte caps below are written as literals. They must not follow
//! `MAX_TOOL_SUMMARY_BYTES` or `MAX_TOOL_NAME_BYTES`, so a larger cap in the
//! implementation fails these fixtures.

use vyane_core::{HarnessStreamEvent, project_session_update};

const SESSION_ID: &str = "sess-1";
const TOOL_CALL_ID: &str = "call-7";

#[test]
fn empty_delta_is_dropped() {
    let event = HarnessStreamEvent::Delta(String::new());
    assert!(project_session_update(SESSION_ID, &event, TOOL_CALL_ID).is_none());
}

#[test]
fn delta_projects_to_agent_message_chunk() {
    let event = HarnessStreamEvent::Delta("hello 你".to_string());
    let note = project_session_update(SESSION_ID, &event, TOOL_CALL_ID).expect("notification");

    assert!(note.get("id").is_none());
    assert_eq!(note["jsonrpc"].as_str(), Some("2.0"));
    assert_eq!(note["method"].as_str(), Some("session/update"));
    assert_eq!(note["params"]["sessionId"].as_str(), Some(SESSION_ID));
    assert_eq!(
        note["params"]["update"]["sessionUpdate"].as_str(),
        Some("agent_message_chunk")
    );
    assert_eq!(
        note["params"]["update"]["content"]["type"].as_str(),
        Some("text")
    );
    assert_eq!(
        note["params"]["update"]["content"]["text"].as_str(),
        Some("hello 你")
    );
    assert!(note["params"]["update"].get("toolCallId").is_none());
    assert_eq!(
        sorted_keys(note.pointer("/params/update").expect("update")),
        vec!["content", "sessionUpdate"]
    );
}

#[test]
fn whitespace_delta_is_kept() {
    let event = HarnessStreamEvent::Delta(" ".to_string());
    let note = project_session_update(SESSION_ID, &event, "").expect("notification");
    assert_eq!(
        note["params"]["update"]["content"]["text"].as_str(),
        Some(" ")
    );
}

#[test]
fn tool_use_projects_to_tool_call() {
    let event = HarnessStreamEvent::ToolUse {
        name: "Read".to_string(),
        summary: r#"{"path":"src/lib.rs"}"#.to_string(),
    };
    let note = project_session_update(SESSION_ID, &event, TOOL_CALL_ID).expect("notification");
    let update = note.pointer("/params/update").expect("update");

    assert!(note.get("id").is_none());
    assert_eq!(note["jsonrpc"].as_str(), Some("2.0"));
    assert_eq!(note["method"].as_str(), Some("session/update"));
    assert_eq!(note["params"]["sessionId"].as_str(), Some(SESSION_ID));
    assert_eq!(update["sessionUpdate"].as_str(), Some("tool_call"));
    assert_eq!(update["toolCallId"].as_str(), Some(TOOL_CALL_ID));
    assert_eq!(update["title"].as_str(), Some("Read"));
    assert_eq!(update["name"].as_str(), Some("Read"));
    assert_eq!(update["kind"].as_str(), Some("other"));
    assert_eq!(update["status"].as_str(), Some("in_progress"));
    assert_eq!(
        update["rawInput"].as_str(),
        Some(r#"{"path":"src/lib.rs"}"#)
    );
    assert_eq!(
        sorted_keys(update),
        vec![
            "kind",
            "name",
            "rawInput",
            "sessionUpdate",
            "status",
            "title",
            "toolCallId",
        ]
    );
}

#[test]
fn tool_call_id_is_caller_supplied() {
    let event = HarnessStreamEvent::ToolUse {
        name: "Read".to_string(),
        summary: "src/lib.rs".to_string(),
    };
    let first = project_session_update(SESSION_ID, &event, "call-1").expect("first");
    let second = project_session_update(SESSION_ID, &event, "call-2").expect("second");
    assert_eq!(
        first
            .pointer("/params/update/toolCallId")
            .and_then(|value| value.as_str()),
        Some("call-1")
    );
    assert_eq!(
        second
            .pointer("/params/update/toolCallId")
            .and_then(|value| value.as_str()),
        Some("call-2")
    );
}

#[test]
fn tool_name_is_capped_at_128_bytes_on_a_char_boundary() {
    let name = format!("{}Z", "n".repeat(128));
    let event = HarnessStreamEvent::ToolUse {
        name,
        summary: "short".to_string(),
    };
    let note = project_session_update(SESSION_ID, &event, TOOL_CALL_ID).expect("notification");
    assert_eq!(
        note.pointer("/params/update/name")
            .and_then(|value| value.as_str()),
        Some("n".repeat(128).as_str())
    );
    assert_eq!(
        note.pointer("/params/update/title")
            .and_then(|value| value.as_str()),
        Some("n".repeat(128).as_str())
    );

    // 127 ASCII bytes plus a 3-byte character. Byte 128 is inside that character.
    let name = format!("{}你", "n".repeat(127));
    assert_eq!(name.len(), 130);
    assert!(!name.is_char_boundary(128));
    let event = HarnessStreamEvent::ToolUse {
        name,
        summary: "short".to_string(),
    };
    let note = project_session_update(SESSION_ID, &event, TOOL_CALL_ID).expect("notification");
    let projected = note
        .pointer("/params/update/name")
        .and_then(|value| value.as_str())
        .expect("name");
    assert_eq!(projected, "n".repeat(127));
    assert_eq!(projected.len(), 127);
    assert!(projected.is_char_boundary(projected.len()));
}

#[test]
fn tool_summary_is_capped_at_1024_bytes() {
    let summary = format!("{}Z", "a".repeat(1024));
    let event = HarnessStreamEvent::ToolUse {
        name: "Read".to_string(),
        summary,
    };
    let note = project_session_update(SESSION_ID, &event, TOOL_CALL_ID).expect("notification");
    let raw = note
        .pointer("/params/update/rawInput")
        .and_then(|value| value.as_str())
        .expect("rawInput");
    assert_eq!(raw, "a".repeat(1024));
    assert_eq!(raw.len(), 1024);
    assert!(!raw.ends_with('Z'));
}

#[test]
fn tool_summary_truncation_keeps_utf8_boundaries() {
    // 1022 ASCII bytes, then U+4F60 (UTF-8 E4 BD A0). Index 1024 is the last
    // byte of that character, which is not a character boundary.
    let summary = format!("{}你tail", "a".repeat(1022));
    assert_eq!(summary.len(), 1022 + "你".len() + "tail".len());
    assert!(!summary.is_char_boundary(1024));
    let event = HarnessStreamEvent::ToolUse {
        name: "Read".to_string(),
        summary,
    };
    let note = project_session_update(SESSION_ID, &event, TOOL_CALL_ID).expect("notification");
    let raw = note
        .pointer("/params/update/rawInput")
        .and_then(|value| value.as_str())
        .expect("rawInput");
    assert_eq!(raw, "a".repeat(1022));
    assert_eq!(raw.len(), 1022);
    assert!(raw.len() <= 1024);
    assert!(raw.is_char_boundary(raw.len()));
    assert!(!raw.contains('你'));

    // The same character fits when the prefix leaves a full 3 bytes under the cap.
    let summary = format!("{}你", "b".repeat(1021));
    assert_eq!(summary.len(), 1024);
    let event = HarnessStreamEvent::ToolUse {
        name: "Read".to_string(),
        summary,
    };
    let note = project_session_update(SESSION_ID, &event, TOOL_CALL_ID).expect("notification");
    let raw = note
        .pointer("/params/update/rawInput")
        .and_then(|value| value.as_str())
        .expect("rawInput");
    assert_eq!(raw.len(), 1024);
    assert!(raw.ends_with('你'));

    // A 4-byte character that begins one byte before the cap is dropped whole.
    let summary = format!("{}😀", "c".repeat(1023));
    assert_eq!("😀".len(), 4);
    assert!(!summary.is_char_boundary(1024));
    let event = HarnessStreamEvent::ToolUse {
        name: "Read".to_string(),
        summary,
    };
    let note = project_session_update(SESSION_ID, &event, TOOL_CALL_ID).expect("notification");
    let raw = note
        .pointer("/params/update/rawInput")
        .and_then(|value| value.as_str())
        .expect("rawInput");
    assert_eq!(raw, "c".repeat(1023));
    assert!(!raw.contains('😀'));
}

fn sorted_keys(value: &serde_json::Value) -> Vec<&str> {
    let mut keys: Vec<&str> = value
        .as_object()
        .expect("object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    keys
}
