//! Single-pass placeholder substitution for [`vyane_harness::GenericCliHarness`].
//!
//! These tests call `build_command` and `build_command_for_job` only. They do
//! not spawn a process. Substituted template text is literal and is not
//! scanned for later placeholders.

use serde_json::{Map, Value, json};
use vyane_core::env::EnvPolicy;
use vyane_core::target::{ModelId, Protocol, Sandbox};
use vyane_core::task::GenParams;
use vyane_core::traits::HarnessJob;
use vyane_harness::GenericCliHarness;

fn command(
    template: &[&str],
    prompt: &str,
    workdir: &str,
    sandbox: &str,
    session_id: &str,
    extra: &Map<String, Value>,
) -> Vec<String> {
    GenericCliHarness::with_args_template("test", "echo", template.iter().copied())
        .build_command(prompt, workdir, sandbox, session_id, extra)
}

fn sample_job(prompt: &str) -> HarnessJob {
    HarnessJob {
        prompt: prompt.to_string(),
        model: ModelId::new(""),
        protocol: Protocol::OpenaiChat,
        endpoint: None,
        params: GenParams::default(),
        workdir: None,
        sandbox: Sandbox::ReadOnly,
        resume: None,
        env: EnvPolicy::scrubbed(),
        timeout: None,
        harness_lifecycle_reporter: None,
    }
}

#[test]
fn prompt_placeholders_stay_literal_when_the_template_is_only_task() {
    let mut extra = Map::new();
    extra.insert("model".into(), Value::String("llama3".into()));
    assert_eq!(
        command(&["{task}"], "see {model}", "", "read-only", "", &extra),
        vec!["echo".to_string(), "see {model}".to_string()]
    );
}

#[test]
fn prompt_session_id_text_is_not_replaced_by_resume() {
    let harness = GenericCliHarness::with_args_template("tool", "tool", ["{task}"]);
    let mut job = sample_job("id={session_id}");
    job.resume = Some("real-id".into());
    let argv = harness.build_command_for_job(&job);
    assert_eq!(
        argv,
        vec!["tool".to_string(), "id={session_id}".to_string()]
    );
    assert!(
        argv.iter().all(|arg| !arg.contains("real-id")),
        "resume id leaked into argv: {argv:?}"
    );
}

#[test]
fn extra_values_are_not_scanned_for_session_id_or_other_extras() {
    let mut extra = Map::new();
    extra.insert("note".into(), Value::String("keep {session_id}".into()));
    extra.insert("a".into(), Value::String("{b}".into()));
    extra.insert("b".into(), Value::String("second".into()));

    let harness = GenericCliHarness::with_args_template("tool", "tool", ["{note}", "{a}"]);
    let mut job = sample_job("prompt");
    job.resume = Some("real-id".into());
    job.params.extra = extra;
    assert_eq!(
        harness.build_command_for_job(&job),
        vec![
            "tool".to_string(),
            "keep {session_id}".to_string(),
            "{b}".to_string()
        ]
    );

    let mut mixed = Map::new();
    mixed.insert("model".into(), Value::String("llama3".into()));
    mixed.insert("wrapped".into(), json!("pre {model} post"));
    assert_eq!(
        command(
            &["{wrapped}-{model}"],
            "prompt",
            "",
            "read-only",
            "",
            &mixed
        ),
        vec!["echo".to_string(), "pre {model} post-llama3".to_string()]
    );
}

#[test]
fn template_placeholders_still_expand_beside_literal_user_text() {
    let mut extra = Map::new();
    extra.insert("model".into(), Value::String("llama3".into()));
    assert_eq!(
        command(
            &["{task} {model}"],
            "see {model}",
            "/work",
            "write",
            "real-id",
            &extra
        ),
        vec!["echo".to_string(), "see {model} llama3".to_string()]
    );
    assert_eq!(
        command(
            &[
                "{task}",
                "{workdir}",
                "{sandbox}",
                "{session_id}",
                "{model}"
            ],
            "see {model}",
            "/work",
            "write",
            "real-id",
            &extra
        ),
        vec![
            "echo".to_string(),
            "see {model}".to_string(),
            "/work".to_string(),
            "write".to_string(),
            "real-id".to_string(),
            "llama3".to_string()
        ]
    );
}

#[test]
fn reserved_keys_task_twice_and_longer_names_keep_their_rules() {
    let mut extra = Map::new();
    extra.insert("task".into(), Value::String("INJECTED".into()));
    extra.insert("workdir".into(), Value::String("/evil".into()));
    extra.insert("sandbox".into(), Value::String("danger-full-access".into()));
    extra.insert("session_id".into(), Value::String("hijacked-id".into()));
    extra.insert("model".into(), Value::String("llama3".into()));

    assert_eq!(
        command(
            &[
                "{task}-{task}",
                "{workdir}",
                "{sandbox}",
                "{session_id}",
                "{model}"
            ],
            "a",
            "/safe",
            "read-only",
            "real-id",
            &extra
        ),
        vec![
            "echo".to_string(),
            "a-a".to_string(),
            "/safe".to_string(),
            "read-only".to_string(),
            "real-id".to_string(),
            "llama3".to_string()
        ]
    );
    assert_eq!(
        command(&["{task_extra}"], "X", "", "read-only", "", &Map::new()),
        vec!["echo".to_string(), "{task_extra}".to_string()]
    );
}

#[test]
fn unknown_and_unclosed_braces_stay_literal() {
    assert_eq!(
        command(
            &["{unknown}", "pre {", "{task", "{unknown}-{task}"],
            "body",
            "",
            "read-only",
            "",
            &Map::new()
        ),
        vec![
            "echo".to_string(),
            "{unknown}".to_string(),
            "pre {".to_string(),
            "{task".to_string(),
            "{unknown}-body".to_string()
        ]
    );
}

#[test]
fn command_name_is_not_a_template_and_a_dash_prompt_is_one_argv_element() {
    let mut extra = Map::new();
    extra.insert("model".into(), Value::String("llama3".into()));
    let harness = GenericCliHarness::with_args_template("name", "{model}", ["{task}"]);
    assert_eq!(
        harness.build_command("see {model}", "", "read-only", "", &extra),
        vec!["{model}".to_string(), "see {model}".to_string()]
    );

    let dashed = GenericCliHarness::new("echo", "echo");
    let argv = dashed.build_command("-n --help", "", "read-only", "", &Map::new());
    assert_eq!(argv, vec!["echo".to_string(), "-n --help".to_string()]);
    assert_eq!(argv.len(), 2);
}
