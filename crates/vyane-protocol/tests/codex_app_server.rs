//! Offline NDJSON replay for the Codex App Server frame codec.
//!
//! No process is spawned. Client frames are encoded by the session and server
//! frames are fed back as bytes.

use serde_json::{Value, json};
use vyane_protocol::codex_app_server::{
    ApprovalDecision, ApprovalKind, ApprovalRequest, CodexAppServerError, CodexAppServerSession,
    DecodedFrame, InitializeParams, ItemPhase, MAX_LINE_BYTES, MAX_PAYLOAD_BYTES,
    MAX_PLAN_STEP_BYTES, MAX_TEXT_BYTES, METHOD_AGENT_DELTA, METHOD_COMMAND_APPROVAL,
    METHOD_FILE_APPROVAL, METHOD_INITIALIZE, METHOD_INITIALIZED, METHOD_THREAD_RESUME,
    METHOD_THREAD_START, METHOD_TURN_INTERRUPT, METHOD_TURN_START, METHOD_TURN_STEER,
    PlanStepStatus, ReasoningKind, RpcId, ServerNotice, ThreadResumeParams, ThreadStartParams,
    ToolKind, TurnInterruptParams, TurnStartParams, TurnStatus, TurnSteerParams,
};

const CANARY: &str = "sk-test-canary0123456789abcd";

fn parsed(line: &str) -> Value {
    assert!(line.ends_with('\n'), "frame must be one NDJSON line");
    assert_eq!(line.matches('\n').count(), 1);
    serde_json::from_str(line.trim_end()).expect("encoded frame is JSON")
}

fn ndjson(values: &[Value]) -> String {
    let mut out = String::new();
    for value in values {
        out.push_str(&serde_json::to_string(value).expect("server frame"));
        out.push('\n');
    }
    out
}

fn one(session: &mut CodexAppServerSession, value: Value) -> DecodedFrame {
    let frames = session
        .push_ndjson(&ndjson(&[value]))
        .expect("inbound frame");
    assert_eq!(frames.len(), 1);
    frames.into_iter().next().expect("one frame")
}

fn client_info() -> InitializeParams<'static> {
    InitializeParams {
        name: "vyane",
        title: Some("Vyane"),
        version: "0.1.0",
        experimental_api: false,
    }
}

fn ready_session() -> CodexAppServerSession {
    let mut session = CodexAppServerSession::new();
    let too_early = session
        .thread_start(&ThreadStartParams {
            model: Some("example-model"),
            cwd: None,
            approval_policy: None,
            sandbox: None,
        })
        .expect_err("thread start before the handshake");
    assert_eq!(too_early, CodexAppServerError::InvalidState);

    let init = session.initialize(&client_info()).expect("initialize");
    let init_json = parsed(&init);
    assert_eq!(init_json["jsonrpc"], "2.0");
    assert_eq!(init_json["method"], METHOD_INITIALIZE);
    assert_eq!(init_json["params"]["clientInfo"]["name"], "vyane");
    assert_eq!(init_json["params"]["clientInfo"]["title"], "Vyane");
    assert!(init_json["params"].get("capabilities").is_none());
    let id = init_json["id"].as_i64().expect("numeric id");

    let too_early = session
        .initialized()
        .expect_err("initialized before the result");
    assert_eq!(too_early, CodexAppServerError::InvalidState);

    let frames = session
        .push_ndjson(&ndjson(&[json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "userAgent": "codex",
                "platformFamily": "unix",
                "platformOs": "linux"
            }
        })]))
        .expect("initialize result");
    match frames.as_slice() {
        [DecodedFrame::InitializeResult(result)] => {
            assert_eq!(result.id, RpcId::Number(id));
            assert_eq!(result.user_agent.as_deref(), Some("codex"));
            assert_eq!(result.platform_family.as_deref(), Some("unix"));
            assert_eq!(result.platform_os.as_deref(), Some("linux"));
        }
        other => panic!("expected initialize result, got {other:?}"),
    }

    let initialized = session.initialized().expect("initialized");
    let note = parsed(&initialized);
    assert_eq!(note["method"], METHOD_INITIALIZED);
    assert!(note.get("id").is_none());
    assert_eq!(note["params"], json!({}));
    let repeated = session.initialized().expect_err("initialized once");
    assert_eq!(repeated, CodexAppServerError::InvalidState);
    session
}

fn assert_no_canary(rendered: &str) {
    assert!(
        !rendered.contains(CANARY),
        "credential leaked into output: {rendered}"
    );
}

#[test]
fn outbound_frames_match_the_app_server_methods() {
    let mut experimental = CodexAppServerSession::new();
    let line = experimental
        .initialize(&InitializeParams {
            name: "vyane",
            title: None,
            version: "0.1.0",
            experimental_api: true,
        })
        .expect("experimental initialize");
    let body = parsed(&line);
    assert_eq!(body["params"]["capabilities"]["experimentalApi"], true);
    assert!(body["params"]["clientInfo"].get("title").is_none());

    let mut session = CodexAppServerSession::new();
    let invalid = session
        .initialize(&InitializeParams {
            name: "",
            title: None,
            version: "0.1.0",
            experimental_api: false,
        })
        .expect_err("empty client name");
    assert_eq!(invalid, CodexAppServerError::InvalidParams);
    let init = session
        .initialize(&client_info())
        .expect("retry initialize");
    let id = parsed(&init)["id"].as_i64().expect("id");
    let failed = one(
        &mut session,
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32600, "message": format!("blocked {CANARY}") }
        }),
    );
    match failed {
        DecodedFrame::RpcError(error) => {
            assert_eq!(error.code, -32600);
            assert_no_canary(&error.message);
            assert!(error.message.contains("[redacted]"));
        }
        other => panic!("expected rpc error, got {other:?}"),
    }
    let init = session
        .initialize(&client_info())
        .expect("initialize after failure");
    assert_ne!(parsed(&init)["id"].as_i64(), Some(id));

    let mut session = ready_session();
    let empty = session
        .turn_start(&TurnStartParams {
            thread_id: "thr_1",
            text: "",
        })
        .expect_err("empty prompt");
    assert_eq!(empty, CodexAppServerError::InvalidParams);
    let start = session
        .thread_start(&ThreadStartParams {
            model: Some("example-model"),
            cwd: Some("/work/project"),
            approval_policy: Some("on-request"),
            sandbox: Some("workspace-write"),
        })
        .expect("thread start");
    let start_json = parsed(&start);
    assert_eq!(start_json["method"], METHOD_THREAD_START);
    assert_eq!(start_json["params"]["model"], "example-model");
    assert_eq!(start_json["params"]["cwd"], "/work/project");
    assert_eq!(start_json["params"]["approvalPolicy"], "on-request");
    assert_eq!(start_json["params"]["sandbox"], "workspace-write");

    let resume = session
        .thread_resume(&ThreadResumeParams {
            thread_id: "thr_123",
            model: Some("example-model"),
            cwd: Some("/work/project"),
        })
        .expect("thread resume");
    let resume_json = parsed(&resume);
    assert_eq!(resume_json["method"], METHOD_THREAD_RESUME);
    assert_eq!(resume_json["params"]["threadId"], "thr_123");

    let turn = session
        .turn_start(&TurnStartParams {
            thread_id: "thr_123",
            text: "Run tests\nand report",
        })
        .expect("turn start");
    let turn_json = parsed(&turn);
    assert_eq!(turn_json["method"], METHOD_TURN_START);
    assert_eq!(turn_json["params"]["threadId"], "thr_123");
    assert_eq!(turn_json["params"]["input"][0]["type"], "text");
    assert_eq!(
        turn_json["params"]["input"][0]["text"],
        "Run tests\nand report"
    );

    let steer = session
        .turn_steer(&TurnSteerParams {
            thread_id: "thr_123",
            expected_turn_id: "turn_456",
            text: "Focus on the failing test",
        })
        .expect("steer");
    let steer_json = parsed(&steer);
    assert_eq!(steer_json["method"], METHOD_TURN_STEER);
    assert_eq!(steer_json["params"]["expectedTurnId"], "turn_456");

    let interrupt = session
        .turn_interrupt(&TurnInterruptParams {
            thread_id: "thr_123",
            turn_id: "turn_456",
        })
        .expect("interrupt");
    let interrupt_json = parsed(&interrupt);
    assert_eq!(interrupt_json["method"], METHOD_TURN_INTERRUPT);
    assert_eq!(interrupt_json["params"]["turnId"], "turn_456");
    assert_eq!(
        session
            .approval_response(&RpcId::Number(99), ApprovalDecision::Decline)
            .expect_err("no approval is open"),
        CodexAppServerError::UnmatchedId
    );
}

#[test]
fn thread_turn_lifecycle_replays_stdio_frames() {
    let mut session = ready_session();
    let start = session
        .thread_start(&ThreadStartParams {
            model: Some("example-model"),
            cwd: Some("/work/project"),
            approval_policy: Some("on-request"),
            sandbox: Some("workspace-write"),
        })
        .expect("thread start");
    let start_id = parsed(&start)["id"].clone();
    match one(
        &mut session,
        json!({
            "id": start_id,
            "result": { "thread": { "id": "thr_123", "preview": "" } }
        }),
    ) {
        DecodedFrame::ThreadReady(thread) => {
            assert_eq!(thread.thread_id, "thr_123");
            assert!(!thread.resumed);
        }
        other => panic!("expected thread result, got {other:?}"),
    }
    match one(
        &mut session,
        json!({
            "method": "thread/started",
            "params": { "thread": { "id": "thr_123" } }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::ThreadStarted { thread_id }) => {
            assert_eq!(thread_id, "thr_123");
        }
        other => panic!("expected thread started, got {other:?}"),
    }

    let turn = session
        .turn_start(&TurnStartParams {
            thread_id: "thr_123",
            text: "Run the tests",
        })
        .expect("turn start");
    let turn_id = parsed(&turn)["id"].clone();
    match one(
        &mut session,
        json!({
            "jsonrpc": "2.0",
            "id": turn_id,
            "result": { "turn": { "id": "turn_456", "status": "inProgress", "items": [], "error": null } }
        }),
    ) {
        DecodedFrame::TurnAccepted(turn) => {
            assert_eq!(turn.turn_id, "turn_456");
            assert_eq!(turn.status, TurnStatus::InProgress);
        }
        other => panic!("expected turn result, got {other:?}"),
    }
    match one(
        &mut session,
        json!({
            "jsonrpc": "2.0",
            "method": "turn/started",
            "params": {
                "threadId": "thr_123",
                "turn": { "id": "turn_456", "status": "inProgress", "items": [], "error": null }
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::TurnStarted {
            turn_id, status, ..
        }) => {
            assert_eq!(turn_id, "turn_456");
            assert_eq!(status, TurnStatus::InProgress);
        }
        other => panic!("expected turn started, got {other:?}"),
    }

    match one(
        &mut session,
        json!({
            "method": "item/started",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "startedAtMs": 1,
                "item": { "type": "agentMessage", "id": "item_msg", "text": "Hello 你" }
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::Item(item)) => {
            assert_eq!(item.item_type, "agentMessage");
            assert_eq!(item.phase, ItemPhase::Started);
            assert_eq!(item.text.as_deref(), Some("Hello 你"));
        }
        other => panic!("expected item start, got {other:?}"),
    }
    match one(
        &mut session,
        json!({
            "method": METHOD_AGENT_DELTA,
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "itemId": "item_msg",
                "delta": " more"
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::TextDelta { delta, .. }) => assert_eq!(delta, " more"),
        other => panic!("expected text delta, got {other:?}"),
    }
    match one(
        &mut session,
        json!({
            "method": "item/reasoning/summaryTextDelta",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "itemId": "item_reason",
                "summaryIndex": 0,
                "delta": "Checking the tests"
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::ReasoningDelta { delta, kind, .. }) => {
            assert_eq!(delta, "Checking the tests");
            assert_eq!(kind, ReasoningKind::Summary { index: 0 });
        }
        other => panic!("expected summary delta, got {other:?}"),
    }
    match one(
        &mut session,
        json!({
            "method": "item/reasoning/textDelta",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "itemId": "item_reason",
                "contentIndex": 1,
                "delta": "raw thought"
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::ReasoningDelta { kind, .. }) => {
            assert_eq!(kind, ReasoningKind::Text { index: 1 });
        }
        other => panic!("expected reasoning text, got {other:?}"),
    }

    match one(
        &mut session,
        json!({
            "method": "item/started",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "item": {
                    "type": "commandExecution",
                    "id": "item_cmd",
                    "command": format!("echo {CANARY}"),
                    "cwd": "/work/project",
                    "status": "inProgress"
                }
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::ToolCall(call)) => {
            assert_eq!(call.kind, ToolKind::Command);
            assert_eq!(call.phase, ItemPhase::Started);
            assert_eq!(call.status, "inProgress");
            assert_no_canary(&call.detail);
            assert!(call.detail.contains("[redacted]"));
        }
        other => panic!("expected command start, got {other:?}"),
    }

    let approval = match one(
        &mut session,
        json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": METHOD_COMMAND_APPROVAL,
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "itemId": "item_cmd",
                "command": format!("echo {CANARY}"),
                "reason": format!("token: {CANARY}")
            }
        }),
    ) {
        DecodedFrame::Approval(request) => request,
        other => panic!("expected approval, got {other:?}"),
    };
    assert_eq!(approval.kind, ApprovalKind::Command);
    assert_eq!(approval.id, RpcId::Number(7));
    let command = approval.command.expect("command");
    let reason = approval.reason.expect("reason");
    assert_no_canary(&command);
    assert_no_canary(&reason);
    assert!(command.contains("[redacted]"));
    assert!(reason.contains("[redacted]"));
    let accept = session
        .approval_response(&approval.id, ApprovalDecision::Accept)
        .expect("accept");
    let accept_json = parsed(&accept);
    assert_eq!(accept_json["method"], METHOD_COMMAND_APPROVAL);
    assert_eq!(accept_json["id"], 7);
    assert_eq!(accept_json["response"]["decision"], "accept");
    assert!(accept_json.get("result").is_none());
    assert_eq!(
        session
            .approval_response(&approval.id, ApprovalDecision::Decline)
            .expect_err("approval already answered"),
        CodexAppServerError::DuplicateId
    );

    match one(
        &mut session,
        json!({
            "method": "item/commandExecution/outputDelta",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "itemId": "item_cmd",
                "delta": format!("stdout {CANARY} done")
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::CommandOutput { delta, .. }) => {
            assert_no_canary(&delta);
            assert!(delta.contains("[redacted]"));
            assert!(delta.contains("stdout"));
            assert!(delta.contains("done"));
        }
        other => panic!("expected command output, got {other:?}"),
    }
    match one(
        &mut session,
        json!({
            "method": "item/completed",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "item": {
                    "type": "commandExecution",
                    "id": "item_cmd",
                    "command": "echo ok",
                    "status": "completed"
                }
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::ToolCall(call)) => {
            assert_eq!(call.phase, ItemPhase::Updated);
            assert_eq!(call.status, "completed");
        }
        other => panic!("expected command update, got {other:?}"),
    }

    match one(
        &mut session,
        json!({
            "method": "item/started",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "item": {
                    "type": "mcpToolCall",
                    "id": "item_mcp",
                    "server": "docs",
                    "tool": "search",
                    "status": "inProgress",
                    "arguments": {}
                }
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::ToolCall(call)) => {
            assert_eq!(call.kind, ToolKind::Mcp);
            assert_eq!(call.phase, ItemPhase::Started);
            assert_eq!(call.name, "search");
            assert_eq!(call.detail, "docs");
        }
        other => panic!("expected mcp start, got {other:?}"),
    }
    match one(
        &mut session,
        json!({
            "method": "item/mcpToolCall/progress",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "itemId": "item_mcp",
                "message": format!("reading {CANARY}")
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::ToolCall(call)) => {
            assert_eq!(call.phase, ItemPhase::Updated);
            assert_no_canary(&call.detail);
        }
        other => panic!("expected mcp progress, got {other:?}"),
    }
    match one(
        &mut session,
        json!({
            "method": "item/completed",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "item": {
                    "type": "dynamicToolCall",
                    "id": "item_dyn",
                    "tool": "format",
                    "status": "completed",
                    "namespace": "workspace"
                }
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::ToolCall(call)) => {
            assert_eq!(call.kind, ToolKind::Dynamic);
            assert_eq!(call.phase, ItemPhase::Updated);
            assert_eq!(call.name, "format");
            assert_eq!(call.detail, "workspace");
        }
        other => panic!("expected dynamic tool update, got {other:?}"),
    }

    let long_step = "你".repeat(200);
    match one(
        &mut session,
        json!({
            "method": "turn/plan/updated",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_456",
                "explanation": format!("password={CANARY}"),
                "plan": [
                    { "step": "Read the config", "status": "completed" },
                    { "step": long_step, "status": "inProgress" },
                    { "step": "Run tests", "status": "pending" }
                ]
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::Plan(plan)) => {
            assert_eq!(plan.steps.len(), 3);
            assert_eq!(plan.steps[0].status, PlanStepStatus::Completed);
            assert_eq!(plan.steps[1].status, PlanStepStatus::InProgress);
            assert_eq!(plan.steps[2].status, PlanStepStatus::Pending);
            assert!(plan.steps[1].step.len() <= MAX_PLAN_STEP_BYTES);
            assert!(plan.steps[1].step.len() < "你".repeat(200).len());
            assert_eq!(
                plan.steps[1].step.chars().count() * 3,
                plan.steps[1].step.len()
            );
            let explanation = plan.explanation.expect("explanation");
            assert_no_canary(&explanation);
            assert!(explanation.contains("[redacted]"));
        }
        other => panic!("expected plan update, got {other:?}"),
    }

    match one(
        &mut session,
        json!({
            "method": "turn/completed",
            "params": {
                "threadId": "thr_123",
                "turn": { "id": "turn_456", "status": "completed", "items": [], "error": null }
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::TurnFinished(turn)) => {
            assert_eq!(turn.status, TurnStatus::Completed);
            assert!(turn.message.is_none());
        }
        other => panic!("expected turn completed, got {other:?}"),
    }

    let steer = session
        .turn_steer(&TurnSteerParams {
            thread_id: "thr_123",
            expected_turn_id: "turn_789",
            text: "Keep going",
        })
        .expect("steer");
    match one(
        &mut session,
        json!({
            "id": parsed(&steer)["id"],
            "result": { "turnId": "turn_789" }
        }),
    ) {
        DecodedFrame::TurnSteered { turn_id, .. } => assert_eq!(turn_id, "turn_789"),
        other => panic!("expected steer result, got {other:?}"),
    }
    let interrupt = session
        .turn_interrupt(&TurnInterruptParams {
            thread_id: "thr_123",
            turn_id: "turn_789",
        })
        .expect("interrupt");
    match one(
        &mut session,
        json!({ "id": parsed(&interrupt)["id"], "result": {} }),
    ) {
        DecodedFrame::TurnInterrupted { .. } => {}
        other => panic!("expected interrupt result, got {other:?}"),
    }
    match one(
        &mut session,
        json!({
            "method": "turn/completed",
            "params": {
                "threadId": "thr_123",
                "turn": { "id": "turn_789", "status": "interrupted", "items": [], "error": null }
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::TurnFinished(turn)) => {
            assert_eq!(turn.status, TurnStatus::Interrupted);
        }
        other => panic!("expected interrupted turn, got {other:?}"),
    }
    match one(
        &mut session,
        json!({
            "method": "error",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_789",
                "willRetry": false,
                "error": { "message": format!("upstream {CANARY}") }
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::Error {
            message,
            will_retry,
            ..
        }) => {
            assert!(!will_retry);
            assert_no_canary(&message);
        }
        other => panic!("expected error notification, got {other:?}"),
    }

    let rendered = format!("{session:?}");
    assert_no_canary(&rendered);
    assert!(!rendered.contains("echo"));
}

#[test]
fn resume_file_change_decline_and_failed_turn() {
    let mut session = ready_session();
    let resume = session
        .thread_resume(&ThreadResumeParams {
            thread_id: "thr_123",
            model: None,
            cwd: Some("/work/project"),
        })
        .expect("resume");
    match one(
        &mut session,
        json!({
            "jsonrpc": "2.0",
            "id": parsed(&resume)["id"],
            "result": { "thread": { "id": "thr_123" } }
        }),
    ) {
        DecodedFrame::ThreadReady(thread) => {
            assert!(thread.resumed);
            assert_eq!(thread.thread_id, "thr_123");
        }
        other => panic!("expected resumed thread, got {other:?}"),
    }
    let turn = session
        .turn_start(&TurnStartParams {
            thread_id: "thr_123",
            text: "Apply the patch",
        })
        .expect("turn");
    one(
        &mut session,
        json!({
            "id": parsed(&turn)["id"],
            "result": { "turn": { "id": "turn_9", "status": "inProgress" } }
        }),
    );
    one(
        &mut session,
        json!({
            "method": "item/started",
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_9",
                "item": {
                    "type": "fileChange",
                    "id": "item_file",
                    "changes": [],
                    "status": "inProgress"
                }
            }
        }),
    );
    let approval = match one(
        &mut session,
        json!({
            "id": "appr-9",
            "method": METHOD_FILE_APPROVAL,
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_9",
                "itemId": "item_file",
                "reason": "write the tree",
                "grantRoot": format!("/work/{CANARY}")
            }
        }),
    ) {
        DecodedFrame::Approval(ApprovalRequest {
            id,
            kind,
            grant_root,
            ..
        }) => {
            assert_eq!(kind, ApprovalKind::FileChange);
            let root = grant_root.expect("grant root");
            assert_no_canary(&root);
            id
        }
        other => panic!("expected file approval, got {other:?}"),
    };
    let decline = session
        .approval_response(&approval, ApprovalDecision::Decline)
        .expect("decline");
    let decline_json = parsed(&decline);
    assert_eq!(decline_json["method"], METHOD_FILE_APPROVAL);
    assert_eq!(decline_json["id"], "appr-9");
    assert_eq!(decline_json["response"]["decision"], "decline");
    match one(
        &mut session,
        json!({
            "method": "turn/completed",
            "params": {
                "threadId": "thr_123",
                "turn": {
                    "id": "turn_9",
                    "status": "failed",
                    "items": [],
                    "error": { "message": format!("denied {CANARY}") }
                }
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::TurnFinished(turn)) => {
            assert_eq!(turn.status, TurnStatus::Failed);
            let message = turn.message.expect("failure message");
            assert_no_canary(&message);
            assert!(message.contains("[redacted]"));
        }
        other => panic!("expected failed turn, got {other:?}"),
    }
}

#[test]
fn protocol_violations_fail_closed_without_panicking() {
    for sample in ["{", "}", "null", "[]", "\"x\"", "1", "true", "{]"] {
        let mut session = CodexAppServerSession::new();
        let err = session.push_ndjson(sample).expect_err("bad frame");
        assert!(matches!(
            err,
            CodexAppServerError::MalformedJson | CodexAppServerError::InvalidFrame
        ));
        assert_eq!(
            session
                .push_ndjson("{\"method\":\"nope\"}")
                .expect_err("poisoned"),
            err
        );
    }
    let mut blank = CodexAppServerSession::new();
    assert!(
        blank
            .push_ndjson("\n\n   \n")
            .expect("blank lines")
            .is_empty()
    );

    let mut session = CodexAppServerSession::new();
    assert_eq!(
        session
            .push_ndjson(r#"{"jsonrpc":"2.0","method":"thread/fork","id":4,"params":{}}"#)
            .expect_err("unknown method"),
        CodexAppServerError::UnknownMethod
    );

    let mut session = CodexAppServerSession::new();
    assert_eq!(
        session
            .push_ndjson(
                r#"{"jsonrpc":"1.0","method":"thread/started","params":{"thread":{"id":"thr"}}}"#
            )
            .expect_err("bad version"),
        CodexAppServerError::InvalidFrame
    );
    let mut session = CodexAppServerSession::new();
    assert_eq!(
        session
            .push_ndjson(r#"{"jsonrpc":"2.0","result":{"ok":true}}"#)
            .expect_err("missing id"),
        CodexAppServerError::MissingId
    );
    let mut session = CodexAppServerSession::new();
    assert_eq!(
        session
            .push_ndjson(r#"{"jsonrpc":"2.0","id":null,"result":{}}"#)
            .expect_err("null id"),
        CodexAppServerError::MissingId
    );
    let mut session = CodexAppServerSession::new();
    assert_eq!(
        session
            .push_ndjson(r#"{"jsonrpc":"2.0","id":true,"result":{}}"#)
            .expect_err("bool id"),
        CodexAppServerError::InvalidId
    );
    let mut session = CodexAppServerSession::new();
    assert_eq!(
        session
            .push_ndjson(r#"{"jsonrpc":"2.0","id":1.5,"result":{}}"#)
            .expect_err("fractional id"),
        CodexAppServerError::InvalidId
    );
    let mut session = CodexAppServerSession::new();
    assert_eq!(
        session
            .push_ndjson(
                r#"{"jsonrpc":"2.0","method":"item/commandExecution/requestApproval","params":{"threadId":"thr","turnId":"turn","itemId":"item"}}"#
            )
            .expect_err("approval without id"),
        CodexAppServerError::MissingId
    );
    let mut session = CodexAppServerSession::new();
    assert_eq!(
        session
            .push_ndjson(r#"{"jsonrpc":"2.0","method":"initialize","params":{}}"#)
            .expect_err("request without id"),
        CodexAppServerError::MissingId
    );
    let mut session = CodexAppServerSession::new();
    assert_eq!(
        session
            .push_ndjson(
                r#"{"jsonrpc":"2.0","method":"thread/started","params":{"thread":{"id":"thr"}}}"#
            )
            .expect_err("notification before handshake"),
        CodexAppServerError::InvalidState
    );
    let mut session = CodexAppServerSession::new();
    assert_eq!(
        session
            .push_ndjson(
                r#"{"jsonrpc":"2.0","id":1,"method":"item/agentMessage/delta","params":{"threadId":"thr","turnId":"turn","itemId":"item","delta":"x"}}"#
            )
            .expect_err("notification with id"),
        CodexAppServerError::InvalidFrame
    );

    let mut session = ready_session();
    let turn = session
        .turn_start(&TurnStartParams {
            thread_id: "thr_123",
            text: "hello",
        })
        .expect("turn");
    let id = parsed(&turn)["id"].clone();
    let result = json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": { "turn": { "id": "turn_1", "status": "inProgress" } }
    });
    one(&mut session, result.clone());
    assert_eq!(
        session
            .push_ndjson(&ndjson(&[result]))
            .expect_err("duplicate id"),
        CodexAppServerError::DuplicateId
    );
    assert_eq!(
        session
            .turn_start(&TurnStartParams {
                thread_id: "thr_123",
                text: "again"
            })
            .expect_err("poisoned"),
        CodexAppServerError::DuplicateId
    );

    let mut session = ready_session();
    one(
        &mut session,
        json!({
            "id": 9,
            "method": METHOD_COMMAND_APPROVAL,
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_1",
                "itemId": "item_1",
                "command": "echo ok"
            }
        }),
    );
    assert_eq!(
        session
            .push_ndjson(&ndjson(&[json!({
                "id": 9,
                "method": METHOD_COMMAND_APPROVAL,
                "params": {
                    "threadId": "thr_123",
                    "turnId": "turn_1",
                    "itemId": "item_1",
                    "command": "echo ok"
                }
            })]))
            .expect_err("duplicate approval id"),
        CodexAppServerError::DuplicateId
    );

    let mut session = CodexAppServerSession::new();
    let mut line = vec![b'{'; MAX_LINE_BYTES + 1];
    line.push(b'\n');
    let err = session.push_chunk(&line).expect_err("overlong line");
    assert_eq!(err, CodexAppServerError::LineTooLong);
    assert_eq!(session.finish().expect_err("still poisoned"), err);
    assert!(!format!("{err} {err:?}").contains(CANARY));

    let mut session = ready_session();
    let blob = format!("{CANARY}{}", "a".repeat(MAX_PAYLOAD_BYTES));
    let err = session
        .push_ndjson(&ndjson(&[json!({
            "jsonrpc": "2.0",
            "method": METHOD_AGENT_DELTA,
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_1",
                "itemId": "item_1",
                "delta": blob
            }
        })]))
        .expect_err("overlong payload");
    assert_eq!(err, CodexAppServerError::PayloadTooLong);
    assert_no_canary(&format!("{err} {err:?}"));
}

#[test]
fn text_is_capped_on_utf8_boundaries_and_credentials_are_masked() {
    let mut session = ready_session();
    let body = "你".repeat(3_000);
    assert!(body.len() > MAX_TEXT_BYTES);
    assert!(body.len() < MAX_PAYLOAD_BYTES);
    match one(
        &mut session,
        json!({
            "method": METHOD_AGENT_DELTA,
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_1",
                "itemId": "item_1",
                "delta": body
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::TextDelta { delta, .. }) => {
            assert!(delta.len() <= MAX_TEXT_BYTES);
            assert_eq!(delta.len(), MAX_TEXT_BYTES - (MAX_TEXT_BYTES % "你".len()));
            assert_eq!(delta.chars().count() * "你".len(), delta.len());
            assert!(delta.len() < "你".repeat(3_000).len());
        }
        other => panic!("expected capped delta, got {other:?}"),
    }
    match one(
        &mut session,
        json!({
            "method": METHOD_AGENT_DELTA,
            "params": {
                "threadId": "thr_123",
                "turnId": "turn_1",
                "itemId": "item_2",
                "delta": format!("note {CANARY} tail")
            }
        }),
    ) {
        DecodedFrame::Notice(ServerNotice::TextDelta { delta, .. }) => {
            assert_no_canary(&delta);
            assert_no_canary(&format!("{delta:?}"));
            assert!(delta.contains("[redacted]"));
            assert!(delta.contains("note"));
            assert!(delta.contains("tail"));
        }
        other => panic!("expected masked delta, got {other:?}"),
    }
}

#[test]
fn chunk_boundaries_do_not_split_utf8_lines() {
    let mut session = ready_session();
    let line = r#"{"jsonrpc":"2.0","method":"item/agentMessage/delta","params":{"threadId":"thr_123","turnId":"turn_1","itemId":"item_1","delta":"你"}}"#;
    let bytes = line.as_bytes();
    let split = line.find('你').expect("multibyte character") + 1;
    assert!(
        session
            .push_chunk(&bytes[..split])
            .expect("partial")
            .is_empty()
    );
    let mut rest = bytes[split..].to_vec();
    rest.push(b'\n');
    let frames = session.push_chunk(&rest).expect("rest of the line");
    match frames.as_slice() {
        [DecodedFrame::Notice(ServerNotice::TextDelta { delta, .. })] => {
            assert_eq!(delta, "你");
        }
        other => panic!("expected reassembled delta, got {other:?}"),
    }

    let trailing = r#"{"method":"turn/completed","params":{"threadId":"thr_123","turn":{"id":"turn_1","status":"completed","error":null}}}"#;
    let frames = session.push_ndjson(trailing).expect("no trailing newline");
    assert!(matches!(
        frames.as_slice(),
        [DecodedFrame::Notice(ServerNotice::TurnFinished(_))]
    ));
}

#[test]
fn unknown_notifications_decode_without_poisoning_the_session() {
    let mut session = ready_session();
    let frames = session
        .push_ndjson(&ndjson(&[
            json!({
                "jsonrpc": "2.0",
                "method": "thread/tokenUsage/updated",
                "params": {
                    "threadId": "thr",
                    "apiKey": CANARY,
                    "usage": {"input": 12, "output": 34}
                }
            }),
            json!({"method": "account/rateLimits/updated"}),
            json!({"method": "heartbeat", "params": [CANARY]}),
            json!({"method": "telemetry/ping", "params": null}),
        ]))
        .expect("unknown notifications are tolerated");
    let methods: Vec<&str> = frames
        .iter()
        .map(|frame| match frame {
            DecodedFrame::Notice(ServerNotice::Unknown { method }) => method.as_str(),
            other => panic!("expected unknown notice, got {other:?}"),
        })
        .collect();
    assert_eq!(
        methods,
        [
            "thread/tokenUsage/updated",
            "account/rateLimits/updated",
            "heartbeat",
            "telemetry/ping",
        ]
    );
    let rendered = format!("{frames:?}");
    assert_no_canary(&rendered);
    assert!(!rendered.contains("usage"));
    assert!(!rendered.contains("threadId"));

    // A long method is capped and a credential-shaped method is masked.
    let long = format!("x/{}", "y".repeat(4096));
    let secret_method = format!("leak/{CANARY}");
    let frames = session
        .push_ndjson(&ndjson(&[
            json!({"method": long, "params": {}}),
            json!({"method": secret_method, "params": {}}),
        ]))
        .expect("long and secret-shaped methods are tolerated");
    match frames.as_slice() {
        [
            DecodedFrame::Notice(ServerNotice::Unknown { method: capped }),
            DecodedFrame::Notice(ServerNotice::Unknown { method: masked }),
        ] => {
            assert!(capped.starts_with("x/y"));
            assert!(capped.len() <= 128);
            assert_no_canary(masked);
            assert!(masked.contains("[redacted]"));
        }
        other => panic!("expected two unknown notices, got {other:?}"),
    }

    // The session is still live: known notifications keep decoding.
    match one(
        &mut session,
        json!({"method": "thread/started", "params": {"thread": {"id": "thr-2"}}}),
    ) {
        DecodedFrame::Notice(ServerNotice::ThreadStarted { thread_id }) => {
            assert_eq!(thread_id, "thr-2");
        }
        other => panic!("expected thread started, got {other:?}"),
    }
}

#[test]
fn unknown_requests_and_bad_methods_still_fail_closed() {
    // An unknown method that carries an id is a server request the client
    // cannot answer, so it still poisons the session.
    for id in [json!(9), json!("req-9")] {
        let mut session = ready_session();
        let err = session
            .push_ndjson(&ndjson(&[json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "item/tool/requestUserInput",
                "params": {"secret": CANARY}
            })]))
            .expect_err("unknown request");
        assert_eq!(err, CodexAppServerError::UnknownMethod);
        assert_no_canary(&format!("{err} {err:?}"));
        assert_eq!(
            session
                .push_ndjson("{\"method\":\"heartbeat\"}\n")
                .expect_err("poisoned"),
            CodexAppServerError::UnknownMethod
        );
    }

    for method in ["", " ", "bad method", "tab\tmethod", "nl\u{7}x"] {
        let mut session = ready_session();
        assert_eq!(
            session
                .push_ndjson(&ndjson(&[json!({"method": method, "params": {}})]))
                .expect_err("bad method"),
            CodexAppServerError::InvalidFrame,
            "method {method:?}"
        );
    }

    for method in [json!(null), json!(7), json!(["heartbeat"]), json!({})] {
        let mut session = ready_session();
        assert_eq!(
            session
                .push_ndjson(&ndjson(&[json!({"method": method})]))
                .expect_err("non-string method"),
            CodexAppServerError::InvalidFrame
        );
    }

    // Unknown notifications are only accepted once the handshake is done.
    let mut session = CodexAppServerSession::new();
    assert_eq!(
        session
            .push_ndjson("{\"method\":\"heartbeat\"}\n")
            .expect_err("before the handshake"),
        CodexAppServerError::InvalidState
    );

    // Size limits still apply to unknown notifications.
    let mut session = ready_session();
    let huge = "z".repeat(MAX_PAYLOAD_BYTES + 1);
    assert_eq!(
        session
            .push_ndjson(&ndjson(&[
                json!({"method": "heartbeat", "params": {"blob": huge}})
            ]))
            .expect_err("payload too long"),
        CodexAppServerError::PayloadTooLong
    );
    let mut session = ready_session();
    let line = format!(
        "{{\"method\":\"heartbeat\",\"params\":{{\"pad\":\"{}\"}}}}\n",
        "p".repeat(MAX_LINE_BYTES)
    );
    assert_eq!(
        session.push_ndjson(&line).expect_err("line too long"),
        CodexAppServerError::LineTooLong
    );
}
