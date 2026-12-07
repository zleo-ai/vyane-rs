//! `vyane roundtable` help, closed-input rejection, and scripted consensus.

mod common;

use std::ffi::OsString;
use std::fs;
use std::path::Path;

use assert_cmd::Command;
use serde_json::Value;
use tempfile::TempDir;

const SENTINEL: &str = "invalid-config.toml";
const SENTINEL_BODY: &str = "this is not valid TOML\n";
const TOPIC: &str = "ship the parser";

fn fixture() -> TempDir {
    let root = common::private_tempdir();
    fs::write(root.path().join(SENTINEL), SENTINEL_BODY).expect("write sentinel config");
    root
}

fn isolated(root: &Path) -> Command {
    let mut command = Command::cargo_bin("vyane").expect("vyane binary");
    command
        .env_clear()
        .env("HOME", root)
        .env("USERPROFILE", root)
        .env("XDG_CONFIG_HOME", root.join("config"))
        .env("XDG_DATA_HOME", root.join("data"))
        .env("VYANE_DATA_DIR", root.join("vyane-data"))
        .env("NO_COLOR", "1")
        .env("TERM", "dumb")
        .env("COLUMNS", "80")
        .env("LC_ALL", "C")
        .current_dir(root)
        .arg("--config")
        .arg(SENTINEL);
    if let Some(profile_file) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", profile_file);
    }
    command
}

fn assert_untouched(root: &Path) {
    assert_eq!(
        fs::read_to_string(root.join(SENTINEL)).expect("read sentinel"),
        SENTINEL_BODY
    );
    let mut names: Vec<OsString> = fs::read_dir(root)
        .expect("read fixture")
        .map(|entry| entry.expect("fixture entry").file_name())
        .collect();
    names.sort();
    assert_eq!(names, vec![OsString::from(SENTINEL)]);
}

fn output_text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).expect("utf-8 output")
}

#[test]
fn roundtable_help_lists_the_command_and_does_not_open_storage() {
    let root = fixture();
    let help = isolated(root.path())
        .args(["roundtable", "--help"])
        .output()
        .expect("roundtable help");
    assert_eq!(help.status.code(), Some(0));
    let stdout = output_text(&help.stdout);
    for needle in [
        "Usage: vyane roundtable",
        "<TOPIC>",
        "--participants",
        "--providers",
        "--max-rounds",
        "--quorum",
        "--threshold",
        "--ballot",
        "--json",
    ] {
        assert!(stdout.contains(needle), "missing {needle} in {stdout}");
    }
    assert!(help.stderr.is_empty());
    assert_untouched(root.path());

    let root_help = isolated(root.path())
        .arg("--help")
        .output()
        .expect("root help");
    assert_eq!(root_help.status.code(), Some(0));
    assert!(output_text(&root_help.stdout).contains("roundtable"));
    assert_untouched(root.path());
}

#[test]
fn invalid_roundtable_input_exits_2_without_storage() {
    let root = fixture();
    let secret = "sk-live-4f9a8b7c6d5e4f3a2b1c";
    let cases: Vec<(Vec<String>, &str, Vec<&str>)> = vec![
        (
            vec![
                "roundtable".into(),
                String::new(),
                "--participants".into(),
                "ada=stub/model".into(),
                "--participants".into(),
                "grace=stub/model".into(),
            ],
            "roundtable topic is empty",
            vec![],
        ),
        (
            vec![
                "roundtable".into(),
                "   ".into(),
                "--participants".into(),
                "ada=stub/model".into(),
                "--participants".into(),
                "grace=stub/model".into(),
            ],
            "roundtable topic is empty",
            vec![],
        ),
        (
            vec!["roundtable".into(), TOPIC.into()],
            "roundtable requires at least 2 participants",
            vec![],
        ),
        (
            vec![
                "roundtable".into(),
                TOPIC.into(),
                "--participants".into(),
                "ada=stub/model".into(),
            ],
            "roundtable requires at least 2 participants",
            vec![],
        ),
        (
            {
                let mut args = vec!["roundtable".to_owned(), TOPIC.to_owned()];
                for index in 0..9 {
                    args.push("--participants".to_owned());
                    args.push(format!("p{index}=stub/model"));
                }
                args
            },
            "roundtable allows at most 8 participants",
            vec![],
        ),
        (
            vec![
                "roundtable".into(),
                TOPIC.into(),
                "--participants".into(),
                "ada=stub/model".into(),
                "--participants".into(),
                "ada=stub/model".into(),
            ],
            "participant id is duplicated",
            vec![],
        ),
        (
            vec![
                "roundtable".into(),
                TOPIC.into(),
                "--participants".into(),
                "ada=stub/model".into(),
                "--participants".into(),
                " ada=stub/model".into(),
            ],
            "participant id is duplicated",
            vec![],
        ),
        (
            vec![
                "roundtable".into(),
                TOPIC.into(),
                "--participants".into(),
                "ada=stub/model".into(),
                "--participants".into(),
                "grace=stub/model".into(),
                "--max-rounds".into(),
                "0".into(),
            ],
            "max rounds must be from 1 through 8",
            vec![],
        ),
        (
            vec![
                "roundtable".into(),
                TOPIC.into(),
                "--participants".into(),
                "ada=stub/model".into(),
                "--participants".into(),
                "grace=stub/model".into(),
                "--max-rounds".into(),
                "9".into(),
            ],
            "max rounds must be from 1 through 8",
            vec![],
        ),
        (
            vec![
                "roundtable".into(),
                TOPIC.into(),
                "--participants".into(),
                "ada=stub/model".into(),
                "--participants".into(),
                "grace=stub/model".into(),
                "--quorum".into(),
                "0".into(),
            ],
            "quorum must be from 1 through the participant count",
            vec![],
        ),
        (
            vec![
                "roundtable".into(),
                TOPIC.into(),
                "--participants".into(),
                "ada=stub/model".into(),
                "--participants".into(),
                "grace=stub/model".into(),
                "--threshold".into(),
                "3".into(),
            ],
            "quorum must be from 1 through the participant count",
            vec![],
        ),
        (
            vec![
                "roundtable".into(),
                format!("review {secret}"),
                "--participants".into(),
                "ada=stub/model".into(),
                "--participants".into(),
                "grace=stub/model".into(),
            ],
            "roundtable topic is too long or not allowed",
            vec![secret, "sk-"],
        ),
        (
            vec![
                "roundtable".into(),
                TOPIC.into(),
                "--participants".into(),
                secret.into(),
                "--participants".into(),
                "grace=stub/model".into(),
            ],
            "participant spec is empty or not allowed",
            vec![secret, "sk-"],
        ),
    ];

    for (args, message, absent) in cases {
        let output = isolated(root.path())
            .args(&args)
            .output()
            .expect("run invalid roundtable");
        let stdout = output_text(&output.stdout);
        let stderr = output_text(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(2),
            "args={args:?} stdout={stdout} stderr={stderr}"
        );
        assert!(
            stderr.contains(message),
            "args={args:?} stdout={stdout} stderr={stderr}"
        );
        assert!(stdout.is_empty(), "{stdout}");
        for secret_text in absent {
            assert!(
                !stdout.contains(secret_text) && !stderr.contains(secret_text),
                "echoed closed input"
            );
        }
        assert_untouched(root.path());
    }
}

fn participants(command: &mut Command) {
    command
        .args(["--participants", "ada=stub/model@reviewer"])
        .args(["--participants", "grace=stub/model@reviewer"]);
}

fn concern_then_support(command: &mut Command) {
    command
        .args(["--ballot", "ada=concern:not yet"])
        .args(["--ballot", "grace=concern:not yet"])
        .args(["--ballot", "ada=support:ship it"])
        .args(["--ballot", "grace=support:ship it"]);
}

#[test]
fn scripted_roundtable_converges_to_stable_json_without_storage() {
    let root = fixture();
    let mut first_command = isolated(root.path());
    first_command
        .args(["roundtable", TOPIC])
        .args(["--providers", "ada=stub/model@reviewer"])
        .args(["--providers", "grace=stub/model@reviewer"])
        .args(["--max-rounds", "2", "--threshold", "2"]);
    concern_then_support(&mut first_command);
    first_command.arg("--json");
    let first = first_command.output().expect("first json run");
    assert_eq!(first.status.code(), Some(0));
    assert!(first.stderr.is_empty());

    let mut second_command = isolated(root.path());
    second_command
        .args(["roundtable", TOPIC])
        .args(["--providers", "ada=stub/model@reviewer"])
        .args(["--providers", "grace=stub/model@reviewer"])
        .args(["--max-rounds", "2", "--threshold", "2"]);
    concern_then_support(&mut second_command);
    second_command.arg("--json");
    let second = second_command.output().expect("second json run");
    assert_eq!(first.stdout, second.stdout);

    let stdout = output_text(&first.stdout);
    assert!(!stdout.contains(TOPIC), "{stdout}");
    let json: Value = serde_json::from_str(&stdout).expect("json document");
    assert_eq!(json["schema"], "vyane-roundtable.v1");
    assert_eq!(json["consensus_state"], "consensus");
    assert_eq!(json["rounds"], 2);
    assert_eq!(json["participants"][0]["id"], "ada");
    assert_eq!(json["participants"][0]["provider"], "stub");
    assert_eq!(json["participants"][0]["model"], "model");
    assert_eq!(json["participants"][0]["role"], "reviewer");
    assert_eq!(json["participants"][0]["status"], "completed");
    assert_eq!(json["participants"][0]["ballots"], 2);
    assert_eq!(json["participants"][0]["failed_turns"], 0);
    assert_eq!(json["participants"][1]["id"], "grace");
    assert_eq!(json["participants"][1]["status"], "completed");
    assert_eq!(json["transcript"][0]["round"], 1);
    assert_eq!(json["transcript"][0]["turns"][0]["stance"], "concern");
    assert_eq!(json["transcript"][0]["turns"][1]["participant"], "grace");
    assert_eq!(json["transcript"][1]["round"], 2);
    assert_eq!(json["transcript"][1]["turns"][0]["stance"], "support");
    assert_eq!(json["transcript"][1]["turns"][0]["reason"], "ship it");
    assert_eq!(json["snapshot"]["verdict"]["kind"], "consensus");
    assert_eq!(json["snapshot"]["verdict"]["round"], 2);
    assert_eq!(json["snapshot"]["verdict"]["support"], 2);
    assert_eq!(json["snapshot"]["verdict"]["quorum"], 2);
    assert!(json.get("topic").is_none());
    assert_untouched(root.path());
}

#[test]
fn scripted_roundtable_prints_a_human_summary_without_storage() {
    let root = fixture();
    let mut command = isolated(root.path());
    command.args(["roundtable", TOPIC, "--max-rounds", "2", "--quorum", "2"]);
    participants(&mut command);
    concern_then_support(&mut command);
    let output = command.output().expect("human summary");
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    let stdout = output_text(&output.stdout);
    assert_eq!(
        stdout,
        "\
verdict: consensus
rounds: 2
ada round 1 concern not yet
grace round 1 concern not yet
ada round 2 support ship it
grace round 2 support ship it
"
    );
    assert!(!stdout.contains(TOPIC));
    assert_untouched(root.path());
}

#[test]
fn threshold_is_passed_to_the_runner_and_changes_the_verdict() {
    let root = fixture();
    let split = [
        "--ballot",
        "ada=support:ship it",
        "--ballot",
        "grace=concern:wait",
    ];

    let mut unanimous = isolated(root.path());
    unanimous.args(["roundtable", TOPIC, "--max-rounds", "1", "--json"]);
    participants(&mut unanimous);
    unanimous.args(split);
    let deadlock = unanimous.output().expect("unanimous miss");
    assert_eq!(deadlock.status.code(), Some(0));
    let deadlock_json: Value = serde_json::from_slice(&deadlock.stdout).expect("deadlock json");
    assert_eq!(deadlock_json["consensus_state"], "deadlock");
    assert_eq!(deadlock_json["snapshot"]["verdict"]["kind"], "deadlock");
    assert_eq!(deadlock_json["rounds"], 1);

    let mut lowered = isolated(root.path());
    lowered.args([
        "roundtable",
        TOPIC,
        "--max-rounds",
        "1",
        "--threshold",
        "1",
        "--json",
    ]);
    participants(&mut lowered);
    lowered.args(split);
    let consensus = lowered.output().expect("threshold one");
    assert_eq!(consensus.status.code(), Some(0));
    let consensus_json: Value = serde_json::from_slice(&consensus.stdout).expect("threshold json");
    assert_eq!(consensus_json["consensus_state"], "consensus");
    assert_eq!(consensus_json["snapshot"]["verdict"]["kind"], "consensus");
    assert_eq!(consensus_json["snapshot"]["verdict"]["quorum"], 1);
    assert_eq!(consensus_json["snapshot"]["verdict"]["support"], 1);
    assert!(!output_text(&consensus.stdout).contains(TOPIC));
    assert_untouched(root.path());
}

#[test]
fn scripted_reasons_are_redacted_by_the_runner() {
    let root = fixture();
    let secret = "sk-live-4f9a8b7c6d5e4f3a2b1c";
    let mut command = isolated(root.path());
    command.args(["roundtable", TOPIC, "--max-rounds", "1", "--json"]);
    participants(&mut command);
    command
        .args(["--ballot", &format!("ada=support:{secret}")])
        .args(["--ballot", "grace=support:ship it"]);
    let output = command.output().expect("redacted run");
    assert_eq!(output.status.code(), Some(0));
    let stdout = output_text(&output.stdout);
    let stderr = output_text(&output.stderr);
    assert!(!stdout.contains(secret) && !stderr.contains(secret));
    assert!(!stdout.contains("sk-") && !stderr.contains("sk-"));
    let json: Value = serde_json::from_str(&stdout).expect("redacted json");
    assert_eq!(json["consensus_state"], "consensus");
    assert_eq!(json["transcript"][0]["turns"][0]["reason"], "[redacted]");
    assert_untouched(root.path());
}
