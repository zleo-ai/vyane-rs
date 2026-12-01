//! Resume-handle grammar. These tests call the public check only.

use vyane_core::{ResumeHandleError, assert_resume_handle};

const UUID: &str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";

#[test]
fn rejects_flag_shaped_handles() {
    assert_eq!(
        assert_resume_handle("--force", ""),
        Err(ResumeHandleError::NotAdapterHandle)
    );
    assert_eq!(
        assert_resume_handle("-f", ""),
        Err(ResumeHandleError::NotAdapterHandle)
    );
}

#[test]
fn accepts_empty_handle() {
    assert_eq!(assert_resume_handle("", ""), Ok(""));
}

#[test]
fn accepts_bounded_adapter_handle() {
    assert_eq!(assert_resume_handle("sess-42", ""), Ok("sess-42"));
}

#[test]
fn rejects_non_uuid_for_cursor() {
    assert_eq!(
        assert_resume_handle("cursor-session", "cursor"),
        Err(ResumeHandleError::CursorNotUuid)
    );
}

#[test]
fn accepts_uuid_for_cursor() {
    assert_eq!(assert_resume_handle(UUID, "cursor"), Ok(UUID));
}

#[test]
fn other_harnesses_accept_session_and_thread_tokens() {
    for harness in ["", "codex-cli", "claude-code"] {
        assert_eq!(
            assert_resume_handle("sess-42", harness),
            Ok("sess-42"),
            "{harness}"
        );
        assert_eq!(
            assert_resume_handle("thread-01ab", harness),
            Ok("thread-01ab"),
            "{harness}"
        );
    }
}

#[test]
fn cursor_aliases_require_a_hyphenated_uuid() {
    for harness in [
        "cursor",
        "cursor-cli",
        "cursor-agent",
        "Cursor",
        " CURSOR-CLI ",
        "Cursor-Agent",
    ] {
        assert_eq!(
            assert_resume_handle("sess-42", harness),
            Err(ResumeHandleError::CursorNotUuid),
            "{harness}"
        );
        assert_eq!(assert_resume_handle(UUID, harness), Ok(UUID), "{harness}");
    }
}

#[test]
fn trims_whitespace_before_the_grammar_check() {
    assert_eq!(assert_resume_handle("   ", ""), Ok(""));
    assert_eq!(assert_resume_handle("  sess-42\n", ""), Ok("sess-42"));
    assert_eq!(
        assert_resume_handle("  --force", "cursor"),
        Err(ResumeHandleError::NotAdapterHandle)
    );
}

#[test]
fn rejects_text_outside_the_adapter_grammar() {
    let too_long = "a".repeat(257);
    assert_eq!(
        assert_resume_handle(&too_long, "codex-cli"),
        Err(ResumeHandleError::NotAdapterHandle)
    );
    let bounded = "a".repeat(256);
    assert_eq!(
        assert_resume_handle(&bounded, "codex-cli"),
        Ok(bounded.as_str())
    );
    for rejected in ["-", "sess 42", "a/b", "sess\n42", "alpha@beta"] {
        assert_eq!(
            assert_resume_handle(rejected, ""),
            Err(ResumeHandleError::NotAdapterHandle),
            "{rejected:?}"
        );
    }
    for accepted in ["a", "9", ".", "_", ":", "name.with_colon:1"] {
        assert_eq!(
            assert_resume_handle(accepted, ""),
            Ok(accepted),
            "{accepted}"
        );
    }
}

#[test]
fn cursor_accepts_only_the_hyphenated_hex_form() {
    let upper = UUID.to_ascii_uppercase();
    assert_eq!(assert_resume_handle(&upper, "cursor"), Ok(upper.as_str()));
    assert_eq!(
        assert_resume_handle("aaaaaaaabbbbccccddddeeeeeeeeeeee", "cursor"),
        Err(ResumeHandleError::CursorNotUuid)
    );
    assert_eq!(
        assert_resume_handle(&format!("{{{UUID}}}"), "cursor"),
        Err(ResumeHandleError::NotAdapterHandle)
    );
}

#[test]
fn errors_do_not_echo_the_rejected_handle() {
    const CANARY: &str = "RESUME_HANDLE_CANARY";
    let flagged = format!("--{CANARY}");
    let Err(error) = assert_resume_handle(&flagged, "cursor") else {
        panic!("flag-shaped handle was accepted");
    };
    let rendered = error.to_string();
    assert!(!rendered.contains(CANARY), "{rendered}");
    assert!(!format!("{error:?}").contains(CANARY));
}
