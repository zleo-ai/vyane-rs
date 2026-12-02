//! Live ledger boundaries: a torn tail stays on its own line, and an empty
//! file gains exactly one terminated record.

#![allow(clippy::unwrap_used)]

use std::path::Path;

use chrono::Utc;
use tempfile::TempDir;
use vyane_core::{
    AdapterTransport, Ledger, ModelId, Protocol, ProviderId, RunQuery, RunRecord, RunStatus,
    Sandbox, Target,
};
use vyane_ledger::JsonlLedger;

fn record(run_id: &str) -> RunRecord {
    RunRecord {
        run_id: run_id.to_string(),
        owner: "local".into(),
        started_at: Utc::now(),
        finished_at: Utc::now(),
        task_digest: "0123456789abcdef".into(),
        task_preview: None,
        workdir: None,
        sandbox: Sandbox::ReadOnly,
        target: Target {
            provider: ProviderId::new("openai"),
            protocol: Protocol::OpenaiChat,
            harness: None,
            model: ModelId::new("gpt-4o-mini"),
        },
        transport: AdapterTransport::DirectHttp,
        attempts: Vec::new(),
        status: RunStatus::Success,
        usage: None,
        cost_usd: None,
        session_id: None,
        output_chars: None,
        error: None,
        labels: Default::default(),
    }
}

fn sidecar(path: &Path) -> std::path::PathBuf {
    let name = path.file_name().unwrap().to_string_lossy();
    path.parent().unwrap().join(format!(".{name}.vyane-lock"))
}

#[tokio::test]
async fn append_after_partial_line_keeps_the_fragment_on_its_own_line() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("partial.jsonl");
    std::fs::write(&path, b"{\"partial\"").unwrap();

    let fresh = record("fresh");
    JsonlLedger::new(&path).append(&fresh).await.unwrap();

    let text = std::fs::read_to_string(&path).unwrap();
    assert!(text.ends_with('\n'), "the new record must end the file");
    assert!(
        !text.starts_with('\n'),
        "repair must not insert a leading blank line"
    );
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    assert_eq!(
        lines.len(),
        2,
        "torn tail and new record are two lines: {text:?}"
    );
    assert_eq!(lines[0], "{\"partial\"\n");
    let mut expected = serde_json::to_string(&fresh).unwrap();
    expected.push('\n');
    assert_eq!(lines[1], expected);
    let parsed: RunRecord = serde_json::from_str(lines[1].trim_end_matches('\n')).unwrap();
    assert_eq!(parsed.run_id, fresh.run_id);
    assert_eq!(parsed.owner, fresh.owner);
    assert_eq!(parsed.started_at, fresh.started_at);
    assert_eq!(parsed.finished_at, fresh.finished_at);
    assert_eq!(parsed.task_digest, fresh.task_digest);
    assert_eq!(parsed.status, fresh.status);
    assert_eq!(parsed.target.model.as_str(), "gpt-4o-mini");
    assert_eq!(parsed.sandbox, fresh.sandbox);

    let ledger = JsonlLedger::new(&path);
    let got = ledger.query(RunQuery::default()).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].run_id, "fresh");
    assert!(sidecar(&path).is_file());
    assert!(!dir.path().join("history-archive").exists());
}

#[tokio::test]
async fn append_to_empty_file_writes_one_terminated_line() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("empty.jsonl");
    std::fs::write(&path, b"").unwrap();

    let fresh = record("only");
    JsonlLedger::new(&path).append(&fresh).await.unwrap();

    let text = std::fs::read_to_string(&path).unwrap();
    let mut expected = serde_json::to_string(&fresh).unwrap();
    expected.push('\n');
    assert_eq!(text, expected);
    assert_eq!(text.lines().count(), 1);
    assert!(text.ends_with('\n'));
    assert!(!text.starts_with('\n'));

    let ledger = JsonlLedger::new(&path);
    let got = ledger.query(RunQuery::default()).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].run_id, "only");
    assert_eq!(ledger.skipped_lines(), 0);
    assert!(sidecar(&path).is_file());
    assert!(!dir.path().join("history-archive").exists());
}
