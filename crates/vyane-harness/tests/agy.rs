//! Unit & integration tests for [`vyane_harness::AgyHarness`].

#![allow(clippy::unwrap_used)]

use std::path::PathBuf;

use serde_json::json;
#[cfg(not(target_os = "linux"))]
use tokio_util::sync::CancellationToken;
use vyane_core::env::EnvPolicy;
use vyane_core::error::ErrorKind;
use vyane_core::target::{
    AuthMaterial, AuthStyle, Endpoint, HarnessKind, ModelId, Protocol, Sandbox, Secret,
};
use vyane_core::task::{Effort, GenParams, HarnessLifecycleReporter};
use vyane_core::traits::{Harness, HarnessJob};
use vyane_harness::AgyHarness;
use vyane_harness::agy::{build_agy_stdin_payload, parse_agy_metadata, parse_agy_output};
use vyane_harness::readonly_view::{VIEW_DBUS_SOCKET_KEY, VIEW_HIDE_PATHS_KEY};

fn base_job(workdir: PathBuf) -> HarnessJob {
    HarnessJob {
        prompt: "summarize README".to_owned(),
        model: ModelId::new("example-model-v1"),
        protocol: Protocol::OpenaiResponses,
        endpoint: None,
        params: GenParams::default(),
        workdir: Some(workdir),
        sandbox: Sandbox::ReadOnly,
        resume: None,
        env: EnvPolicy::scrubbed(),
        timeout: None,
        harness_lifecycle_reporter: None,
    }
}

#[test]
fn kind_is_other_agy_and_vendor_argv_keeps_attached_p_flag() {
    let dir = tempfile::tempdir().unwrap();
    let harness = AgyHarness::with_binary("custom-agy")
        .with_allowed_models(["example-model-v1", "example-model-v2"]);

    assert_eq!(harness.kind(), HarnessKind::Other("agy".to_owned()));

    let mut job = base_job(dir.path().to_path_buf());
    job.params.effort = Some(Effort::High);
    job.resume = Some("conv-123".to_owned());
    // Allowed metadata / identity / view keys are cleanly stripped without error.
    job.params.extra.insert("provider".to_owned(), json!("agy"));
    job.params
        .extra
        .insert("owner_user_id".to_owned(), json!("owner-a"));
    job.params
        .extra
        .insert("bound-owner".to_owned(), json!("owner-a"));
    job.params.extra.insert("run_id".to_owned(), json!("r1"));
    job.params
        .extra
        .insert(VIEW_DBUS_SOCKET_KEY.to_owned(), json!("/tmp/bus.sock"));
    job.params
        .extra
        .insert(VIEW_HIDE_PATHS_KEY.to_owned(), json!(["/tmp/hide-me"]));

    let prepared = harness.prepare_launch(&job).unwrap();
    assert_eq!(
        prepared.vendor_argv,
        vec![
            "custom-agy",
            "-p=",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--disable-slash-commands",
            "--model",
            "example-model-v1",
            "--effort",
            "high",
            "--conversation",
            "conv-123",
            "--add-dir",
            &dir.path().to_string_lossy(),
        ]
    );
    assert_eq!(
        prepared.stdin_payload,
        build_agy_stdin_payload("summarize README")
    );
    assert_eq!(prepared.dbus_socket.as_deref(), Some("/tmp/bus.sock"));
    assert_eq!(prepared.hide_paths, vec![PathBuf::from("/tmp/hide-me")]);
}

#[test]
fn rejects_write_full_sandbox_endpoint_reporter_and_strict_options() {
    let dir = tempfile::tempdir().unwrap();
    let harness = AgyHarness::new().with_allowed_models(["allowed-model"]);

    // 1. Write and Full sandboxes are refused before spawn.
    for sandbox in [Sandbox::Write, Sandbox::Full] {
        let mut job = base_job(dir.path().to_path_buf());
        job.model = ModelId::new("allowed-model");
        job.sandbox = sandbox;
        let err = harness.prepare_launch(&job).unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
    }

    // 2. Non-empty endpoint base_url or auth is refused.
    let mut job_url = base_job(dir.path().to_path_buf());
    job_url.model = ModelId::new("allowed-model");
    job_url.endpoint = Some(Endpoint {
        base_url: "https://example.com/v1".to_owned(),
        auth: None,
    });
    assert_eq!(
        harness.prepare_launch(&job_url).unwrap_err().kind,
        ErrorKind::Unsupported
    );

    let mut job_auth = base_job(dir.path().to_path_buf());
    job_auth.model = ModelId::new("allowed-model");
    job_auth.endpoint = Some(Endpoint {
        base_url: String::new(),
        auth: Some(AuthMaterial {
            style: AuthStyle::Bearer,
            secret: Secret::new("secret"),
        }),
    });
    assert_eq!(
        harness.prepare_launch(&job_auth).unwrap_err().kind,
        ErrorKind::Unsupported
    );

    // 3. Lifecycle reporter is refused because stdin carries the prompt.
    let mut job_rep = base_job(dir.path().to_path_buf());
    job_rep.model = ModelId::new("allowed-model");
    job_rep.harness_lifecycle_reporter = Some(HarnessLifecycleReporter::new(|_| Ok(())));
    assert_eq!(
        harness.prepare_launch(&job_rep).unwrap_err().kind,
        ErrorKind::Unsupported
    );

    // 4. Model validation: empty, whitespace, slash prefix, leading dash, not allowlisted.
    for bad_model in [
        "",
        " allowed-model",
        "allowed-model ",
        "agy/allowed-model",
        "-bad",
        "other-model",
    ] {
        let mut job = base_job(dir.path().to_path_buf());
        job.model = ModelId::new(bad_model);
        assert!(
            harness.prepare_launch(&job).is_err(),
            "expected bad model to fail: {bad_model:?}"
        );
    }

    // 5. Effort validation: xhigh and arbitrary values refused.
    let mut job_xhigh = base_job(dir.path().to_path_buf());
    job_xhigh.model = ModelId::new("allowed-model");
    job_xhigh.params.effort = Some(Effort::Xhigh);
    assert_eq!(
        harness.prepare_launch(&job_xhigh).unwrap_err().kind,
        ErrorKind::Unsupported
    );

    let mut job_max = base_job(dir.path().to_path_buf());
    job_max.model = ModelId::new("allowed-model");
    job_max
        .params
        .extra
        .insert("effort".to_owned(), json!("max"));
    assert_eq!(
        harness.prepare_launch(&job_max).unwrap_err().kind,
        ErrorKind::Unsupported
    );

    // 6. Unknown extra_args key refused (no transparent passthrough).
    let mut job_extra = base_job(dir.path().to_path_buf());
    job_extra.model = ModelId::new("allowed-model");
    job_extra
        .params
        .extra
        .insert("yolo".to_owned(), json!(true));
    let err = harness.prepare_launch(&job_extra).unwrap_err();
    assert_eq!(err.kind, ErrorKind::Unsupported);
    assert!(err.message.contains("yolo"));
}

#[test]
fn parse_ndjson_roundtrip_and_metadata() {
    let lines = vec![
        "starting agy...".to_owned(),
        r#"{"event":"init","init":{"model":"example-model-v1","cwd":"/work"}}"#.to_owned(),
        r#"{"event":"step_update","text":"working"}"#.to_owned(),
        r#"{"event":"result","result":{"status":"SUCCESS","response":"done","conversation_id":"conv-9","duration_seconds":2.5,"usage":{"input_tokens":10,"output_tokens":20,"thinking_tokens":5,"cache_read_tokens":4,"total_tokens":35}}}"#.to_owned(),
    ];
    let parsed = parse_agy_output(&lines);
    assert_eq!(parsed.text, "done");
    assert_eq!(parsed.session_id, "conv-9");
    assert!(parsed.error.is_empty());
    let usage = parsed.usage.unwrap();
    assert_eq!(usage.input_tokens, 10);
    assert_eq!(usage.output_tokens, 20);
    assert_eq!(usage.reasoning_tokens, Some(5));
    assert_eq!(usage.cached_input_tokens, Some(4));

    let meta = parse_agy_metadata(&lines);
    assert_eq!(meta.model.as_deref(), Some("example-model-v1"));
    assert_eq!(meta.duration_ms, Some(2500));
}

#[cfg(not(target_os = "linux"))]
#[tokio::test]
async fn non_linux_fails_closed_without_running_bare_agy() {
    let dir = tempfile::tempdir().unwrap();
    let harness = AgyHarness::new();
    assert!(!harness.available().await);

    let job = base_job(dir.path().to_path_buf());
    let err = harness
        .run(job, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Unsupported);
    assert!(err.message.contains("bwrap"));
}

#[cfg(target_os = "linux")]
mod linux {
    use std::ffi::OsString;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use vyane_harness::readonly_view::is_readonly_view_argv;

    #[test]
    fn linux_readonly_view_wraps_vendor_argv_and_fails_closed_when_bwrap_missing() {
        let root = tempfile::tempdir().unwrap();
        let workdir = root.path().join("work");
        let state_dir = root.path().join("state");
        let bin_dir = root.path().join("bin");
        fs::create_dir_all(&workdir).unwrap();
        fs::create_dir_all(&state_dir).unwrap();
        fs::create_dir_all(&bin_dir).unwrap();

        let harness = AgyHarness::with_binary("agy").with_state_dir(&state_dir);
        let job = base_job(workdir.clone());

        // Missing bwrap fails closed with Unsupported.
        let empty_dir = root.path().join("empty");
        fs::create_dir_all(&empty_dir).unwrap();
        let empty_path = OsString::from(&empty_dir);
        let missing_err = harness
            .build_readonly_view_argv(&job, Some(&empty_path))
            .unwrap_err();
        assert_eq!(missing_err.kind, ErrorKind::Unsupported);
        assert!(missing_err.message.contains("bwrap"));

        // With a bwrap binary on PATH, the wrapped argv starts with the
        // read-only view prefix and ends with `-- agy -p= ...`.
        let fake_bwrap = bin_dir.join("bwrap");
        fs::write(&fake_bwrap, "#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&fake_bwrap, fs::Permissions::from_mode(0o755)).unwrap();
        let path_val = OsString::from(&bin_dir);

        let (wrapped, _prepared, resolved_state) = harness
            .build_readonly_view_argv(&job, Some(&path_val))
            .unwrap();
        assert_eq!(resolved_state, state_dir);
        assert!(is_readonly_view_argv(&wrapped));
        let sep_idx = wrapped.iter().position(|tok| tok == "--").unwrap();
        assert_eq!(wrapped[sep_idx + 1], "agy");
        assert_eq!(wrapped[sep_idx + 2], "-p=");
    }
}
