//! GitHub fine-grained, server, and user-to-server token detection.

use vyane_config::security::{SecurityPolicyConfig, scan_text};

fn scan(text: &str) -> vyane_config::security::SecurityResult {
    scan_text(text, &SecurityPolicyConfig::default())
}

#[test]
fn detects_github_fine_grained_pat() {
    let secret = format!("github_pat_{}_{}", "A".repeat(22), "B".repeat(30));
    let result = scan(&secret);
    assert!(!result.passed);
    let finding = result
        .findings
        .iter()
        .find(|finding| finding.pattern_name == "github_fine_grained")
        .expect("fine-grained PAT must be reported");
    assert_ne!(finding.matched_text, secret);
    assert!(
        result
            .findings
            .iter()
            .all(|finding| !finding.matched_text.contains(&secret)),
        "raw token must not appear in findings: {:?}",
        result.findings
    );
}

#[test]
fn detects_github_server_token() {
    let secret = format!("ghs_{}", "a".repeat(36));
    let result = scan(&secret);
    assert!(!result.passed);
    assert!(
        result
            .findings
            .iter()
            .any(|finding| finding.pattern_name == "github_server")
    );
    assert!(
        result
            .findings
            .iter()
            .all(|finding| !finding.matched_text.contains(&secret))
    );
}

#[test]
fn detects_github_user_to_server_token() {
    let secret = format!("ghu_{}", "a".repeat(36));
    let result = scan(&secret);
    assert!(!result.passed);
    assert!(
        result
            .findings
            .iter()
            .any(|finding| finding.pattern_name == "github_user_to_server")
    );
    assert!(
        result
            .findings
            .iter()
            .all(|finding| !finding.matched_text.contains(&secret))
    );
}

#[test]
fn classic_ghp_token_still_reports_only_github_pat() {
    let secret = format!("ghp_{}", "a".repeat(36));
    let result = scan(&secret);
    assert!(!result.passed);
    let names: Vec<_> = result
        .findings
        .iter()
        .map(|finding| finding.pattern_name.as_str())
        .collect();
    assert_eq!(names, vec!["github_pat"]);
}

#[test]
fn short_prefix_and_plain_word_are_not_findings() {
    for text in [
        "github_pat_short",
        "the word github_pat appears in ordinary prose",
    ] {
        let result = scan(text);
        assert!(
            result.findings.is_empty(),
            "{text:?} produced {:?}",
            result.findings
        );
        assert!(result.passed);
    }
}
