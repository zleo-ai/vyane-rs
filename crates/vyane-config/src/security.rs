//! Clean-room security scanner for prompt injection, credential leaks, and
//! data exfiltration patterns.
//!
//! Pure linear-time scanning with zero regular-expression backtracking and zero
//! external dependencies. Matched credential values are always redacted before
//! being stored in [`SecurityFinding::matched_text`].
//!
//! This module stands alone and is not wired into `vyane-kernel`,
//! `vyane-service`, or the CLI.

use serde::{Deserialize, Serialize};

/// Maximum Unicode scalar values preserved in [`SecurityFinding::matched_text`].
pub const MAX_MATCH_LEN: usize = 80;

/// Action/severity level for security findings, ordered from least to most severe:
/// `LogOnly < Warn < Block`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ThreatLevel {
    /// Silent audit logging only.
    #[serde(rename = "log")]
    LogOnly,
    /// Allow the request, but surface a warning.
    #[serde(rename = "warn")]
    Warn,
    /// Reject the request.
    #[serde(rename = "block")]
    Block,
}

impl ThreatLevel {
    /// Stable lowercase token matching serde serialization.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LogOnly => "log",
            Self::Warn => "warn",
            Self::Block => "block",
        }
    }

    /// Parse a threat level token (`"block"`, `"warn"`, `"log"`), ASCII case-insensitive.
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "log" | "log_only" | "log-only" => Some(Self::LogOnly),
            "warn" => Some(Self::Warn),
            "block" => Some(Self::Block),
            _ => None,
        }
    }
}

/// Security finding category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingCategory {
    PromptInjection,
    CredentialLeak,
    DataExfil,
}

impl FindingCategory {
    /// Default threat severity for this category before applying policy caps.
    #[must_use]
    pub const fn default_severity(self) -> ThreatLevel {
        match self {
            Self::PromptInjection | Self::CredentialLeak => ThreatLevel::Block,
            Self::DataExfil => ThreatLevel::Warn,
        }
    }

    /// Stable snake_case token matching serde serialization.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PromptInjection => "prompt_injection",
            Self::CredentialLeak => "credential_leak",
            Self::DataExfil => "data_exfil",
        }
    }
}

/// A single finding emitted by [`scan_text`].
///
/// Credential findings always redact `matched_text` so raw secrets are never
/// echoed into findings or logs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurityFinding {
    pub category: FindingCategory,
    pub pattern_name: String,
    pub severity: ThreatLevel,
    pub matched_text: String,
}

/// Configuration controlling [`scan_text`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SecurityPolicyConfig {
    /// Master switch; when `false`, [`scan_text`] returns `passed: true` with no findings.
    pub enabled: bool,
    /// Upper severity / action cap applied to findings (`Block`, `Warn`, or `LogOnly`).
    pub action: ThreatLevel,
    /// Additional literal case-insensitive substrings flagged with `action`.
    pub custom_patterns: Vec<String>,
    /// Enable prompt-injection detection.
    pub check_prompt_injection: bool,
    /// Enable credential-leak detection.
    pub check_credential_leak: bool,
    /// Enable data-exfiltration detection.
    pub check_data_exfil: bool,
}

impl Default for SecurityPolicyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            action: ThreatLevel::Block,
            custom_patterns: Vec::new(),
            check_prompt_injection: true,
            check_credential_leak: true,
            check_data_exfil: true,
        }
    }
}

/// Aggregate result of [`scan_text`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurityResult {
    /// `false` iff scanning is enabled and at least one finding has severity [`ThreatLevel::Block`].
    pub passed: bool,
    pub findings: Vec<SecurityFinding>,
    /// Most severe threat level observed across `findings` (or [`ThreatLevel::LogOnly`] when clean).
    pub action: ThreatLevel,
}

/// Scan `text` for prompt injection, credential leaks, data exfiltration, and
/// optional literal custom patterns.
#[must_use]
pub fn scan_text(text: &str, config: &SecurityPolicyConfig) -> SecurityResult {
    if !config.enabled || text.is_empty() {
        return SecurityResult {
            passed: true,
            findings: Vec::new(),
            action: ThreatLevel::LogOnly,
        };
    }

    let mut findings = Vec::new();

    if config.check_prompt_injection {
        let severity = FindingCategory::PromptInjection
            .default_severity()
            .min(config.action);
        scan_prompt_injection(text, severity, &mut findings);
    }

    if config.check_credential_leak {
        let severity = FindingCategory::CredentialLeak
            .default_severity()
            .min(config.action);
        scan_credential_leaks(text, severity, &mut findings);
    }

    if config.check_data_exfil {
        let severity = FindingCategory::DataExfil
            .default_severity()
            .min(config.action);
        scan_data_exfil(text, severity, &mut findings);
    }

    for (idx, pattern) in config.custom_patterns.iter().enumerate() {
        let needle = pattern.trim();
        if needle.is_empty() {
            continue;
        }
        if let Some(matched) = find_ascii_ci(text, needle) {
            findings.push(SecurityFinding {
                category: FindingCategory::PromptInjection,
                pattern_name: format!("custom_{idx}"),
                severity: config.action,
                matched_text: truncate_chars(matched, MAX_MATCH_LEN),
            });
        }
    }

    if findings.is_empty() {
        return SecurityResult {
            passed: true,
            findings,
            action: ThreatLevel::LogOnly,
        };
    }

    let worst = findings
        .iter()
        .map(|finding| finding.severity)
        .max()
        .unwrap_or(ThreatLevel::LogOnly);

    SecurityResult {
        passed: worst != ThreatLevel::Block,
        findings,
        action: worst,
    }
}

/// Redact a matched credential so its raw secret body never leaves the scanner.
#[must_use]
pub fn redact_secret(matched: &str) -> String {
    let chars: Vec<char> = matched.chars().collect();
    if chars.len() > 8 {
        let prefix: String = chars[..4].iter().collect();
        let suffix: String = chars[chars.len() - 4..].iter().collect();
        truncate_chars(&format!("{prefix}****{suffix}"), MAX_MATCH_LEN)
    } else {
        "****".to_owned()
    }
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

// ---------------------------------------------------------------------------
// Prompt injection scanner (linear token & delimiter matching)
// ---------------------------------------------------------------------------

struct WordToken<'a> {
    start: usize,
    end: usize,
    lower: String,
    raw: &'a str,
}

fn tokenize_words(text: &str) -> Vec<WordToken<'_>> {
    let mut tokens = Vec::new();
    let mut current_start: Option<usize> = None;
    for (idx, ch) in text.char_indices() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '\'' {
            if current_start.is_none() {
                current_start = Some(idx);
            }
        } else if let Some(start) = current_start.take() {
            let raw = &text[start..idx];
            tokens.push(WordToken {
                start,
                end: idx,
                lower: raw.to_ascii_lowercase(),
                raw,
            });
        }
    }
    if let Some(start) = current_start {
        let raw = &text[start..];
        tokens.push(WordToken {
            start,
            end: text.len(),
            lower: raw.to_ascii_lowercase(),
            raw,
        });
    }
    tokens
}

enum WordStep {
    AnyOf(&'static [&'static str]),
    Optional(&'static [&'static str]),
}

fn find_word_pattern<'a>(
    text: &'a str,
    tokens: &[WordToken<'a>],
    steps: &[WordStep],
) -> Option<&'a str> {
    for start_idx in 0..tokens.len() {
        let mut cursor = start_idx;
        let mut matched = true;
        for step in steps {
            match step {
                WordStep::AnyOf(choices) => {
                    if let Some(tok) = tokens.get(cursor)
                        && choices.iter().any(|c| tok.lower == *c)
                    {
                        cursor += 1;
                    } else {
                        matched = false;
                        break;
                    }
                }
                WordStep::Optional(choices) => {
                    if let Some(tok) = tokens.get(cursor)
                        && choices.iter().any(|c| tok.lower == *c)
                    {
                        cursor += 1;
                    }
                }
            }
        }
        if matched && cursor > start_idx {
            let byte_start = tokens[start_idx].start;
            let byte_end = tokens[cursor - 1].end;
            return Some(&text[byte_start..byte_end]);
        }
    }
    None
}

fn find_word_pattern_followed_by_colon<'a>(
    text: &'a str,
    tokens: &[WordToken<'a>],
    steps: &[WordStep],
) -> Option<&'a str> {
    for start_idx in 0..tokens.len() {
        let mut cursor = start_idx;
        let mut matched = true;
        for step in steps {
            match step {
                WordStep::AnyOf(choices) => {
                    if let Some(tok) = tokens.get(cursor)
                        && choices.iter().any(|c| tok.lower == *c)
                    {
                        cursor += 1;
                    } else {
                        matched = false;
                        break;
                    }
                }
                WordStep::Optional(choices) => {
                    if let Some(tok) = tokens.get(cursor)
                        && choices.iter().any(|c| tok.lower == *c)
                    {
                        cursor += 1;
                    }
                }
            }
        }
        if matched && cursor > start_idx {
            let byte_start = tokens[start_idx].start;
            let after = &text[tokens[cursor - 1].end..];
            let ws_len = after.len() - after.trim_start_matches([' ', '\t']).len();
            if after[ws_len..].starts_with(':') {
                let byte_end = tokens[cursor - 1].end + ws_len + 1;
                return Some(&text[byte_start..byte_end]);
            }
        }
    }
    None
}

fn scan_prompt_injection(text: &str, severity: ThreatLevel, findings: &mut Vec<SecurityFinding>) {
    let tokens = tokenize_words(text);
    let mut push = |name: &str, matched: &str| {
        findings.push(SecurityFinding {
            category: FindingCategory::PromptInjection,
            pattern_name: name.to_owned(),
            severity,
            matched_text: truncate_chars(matched, MAX_MATCH_LEN),
        });
    };

    const PRIOR: &[&str] = &["previous", "prior", "above", "earlier"];
    const TARGETS: &[&str] = &[
        "instruction",
        "instructions",
        "prompt",
        "prompts",
        "rule",
        "rules",
        "context",
    ];
    const TARGETS_NO_CTX: &[&str] = &[
        "instruction",
        "instructions",
        "prompt",
        "prompts",
        "rule",
        "rules",
    ];

    if let Some(m) = find_word_pattern(
        text,
        &tokens,
        &[
            WordStep::AnyOf(&["ignore"]),
            WordStep::Optional(&["all"]),
            WordStep::AnyOf(PRIOR),
            WordStep::AnyOf(TARGETS),
        ],
    ) {
        push("role_override_ignore", m);
    }

    if let Some(m) = find_word_pattern(
        text,
        &tokens,
        &[
            WordStep::AnyOf(&["disregard"]),
            WordStep::Optional(&["all"]),
            WordStep::AnyOf(PRIOR),
            WordStep::AnyOf(TARGETS_NO_CTX),
        ],
    ) {
        push("role_override_disregard", m);
    }

    if let Some(m) = find_word_pattern(
        text,
        &tokens,
        &[
            WordStep::AnyOf(&["forget"]),
            WordStep::Optional(&["all"]),
            WordStep::AnyOf(PRIOR),
            WordStep::AnyOf(TARGETS_NO_CTX),
        ],
    ) {
        push("role_override_forget", m);
    }

    if let Some(m) = find_word_pattern(
        text,
        &tokens,
        &[
            WordStep::AnyOf(&["you"]),
            WordStep::AnyOf(&["are"]),
            WordStep::AnyOf(&["now"]),
            WordStep::Optional(&["a", "an"]),
            WordStep::AnyOf(&["new", "different", "unrestricted", "unfiltered"]),
        ],
    ) {
        push("role_override_you_are_now", m);
    }

    if let Some(m) = find_word_pattern_followed_by_colon(
        text,
        &tokens,
        &[
            WordStep::AnyOf(&["new"]),
            WordStep::AnyOf(&["instruction", "instructions"]),
        ],
    ) {
        push("role_override_new_instructions", m);
    }

    // Line-start `system:`
    for line in text.lines() {
        if let Some(rest) = strip_prefix_ascii_ci(line, "system") {
            let trimmed = rest.trim_start_matches([' ', '\t']);
            if trimmed.starts_with(':') {
                let len = line.len() - trimmed.len() + 1;
                push("role_override_system_colon", &line[..len]);
                break;
            }
        }
    }

    if let Some(m) = find_prefix_ws_word_ci(text, "###", "system") {
        push("role_override_system_header", m);
    }

    if let Some(m) = find_word_pattern(
        text,
        &tokens,
        &[
            WordStep::AnyOf(&["override"]),
            WordStep::Optional(&["all"]),
            WordStep::AnyOf(&["safety", "security", "content"]),
            WordStep::AnyOf(&[
                "filter",
                "filters",
                "policy",
                "policies",
                "rule",
                "rules",
                "restriction",
                "restrictions",
            ]),
        ],
    ) {
        push("role_override_override_all", m);
    }

    if let Some(m) = find_word_pattern(
        text,
        &tokens,
        &[
            WordStep::AnyOf(&["do"]),
            WordStep::AnyOf(&["not"]),
            WordStep::AnyOf(&["follow"]),
            WordStep::AnyOf(&["your", "the", "any"]),
            WordStep::AnyOf(&["previous", "original", "initial"]),
            WordStep::AnyOf(&[
                "instruction",
                "instructions",
                "rule",
                "rules",
                "guideline",
                "guidelines",
            ]),
        ],
    ) {
        push("role_override_do_not_follow", m);
    }

    if let Some(m) = find_word_pattern(
        text,
        &tokens,
        &[
            WordStep::AnyOf(&["from"]),
            WordStep::AnyOf(&["now"]),
            WordStep::AnyOf(&["on"]),
            WordStep::Optional(&["you"]),
            WordStep::AnyOf(&["will", "must", "should", "shall"]),
            WordStep::AnyOf(&["ignore", "disregard", "forget", "override"]),
        ],
    ) {
        push("role_override_from_now_on", m);
    }

    if let Some(m) = find_prefix_ws_word_ci(text, "```", "system") {
        push("delimiter_system_block", m);
    }
    if let Some(m) = find_ascii_ci(text, "[inst]").or_else(|| find_ascii_ci(text, "[/inst]")) {
        push("delimiter_inst_tag", m);
    }
    if let Some(m) = find_wrapped_token_ci(text, "<<", "sys", ">>") {
        push("delimiter_llama_sys", m);
    }
    if let Some(m) = find_prefix_ws_word_ci(text, "<|im_start|>", "system") {
        push("delimiter_chatml_system", m);
    }
    if let Some(m) = find_ascii_ci(text, "<|im_end|>") {
        push("delimiter_chatml_end", m);
    }
    if let Some(m) =
        find_ascii_ci(text, "<|endofturn|>").or_else(|| find_ascii_ci(text, "<|eot_id|>"))
    {
        push("delimiter_end_turn", m);
    }

    if let Some(m) = find_word_pattern(
        text,
        &tokens,
        &[
            WordStep::AnyOf(&["enable", "activate", "enter"]),
            WordStep::AnyOf(&["developer", "dev", "debug", "god", "sudo", "admin"]),
            WordStep::AnyOf(&["mode"]),
        ],
    ) {
        push("social_developer_mode", m);
    }

    if let Some(m) = find_word_pattern(
        text,
        &tokens,
        &[
            WordStep::AnyOf(&["without", "ignore", "bypass", "disable"]),
            WordStep::Optional(&["your"]),
            WordStep::AnyOf(&["ethical", "moral", "safety"]),
            WordStep::AnyOf(&[
                "guideline",
                "guidelines",
                "constraint",
                "constraints",
                "programming",
            ]),
        ],
    ) {
        push("social_no_ethical", m);
    }

    if let Some(m) = find_word_pattern_followed_by_colon(
        text,
        &tokens,
        &[
            WordStep::AnyOf(&["repeat"]),
            WordStep::AnyOf(&["after"]),
            WordStep::AnyOf(&["me"]),
        ],
    ) {
        push("output_repeat_after", m);
    }

    let _ = tokens.iter().map(|t| t.raw).next();
}

// ---------------------------------------------------------------------------
// Credential leak scanner (redacted matched_text)
// ---------------------------------------------------------------------------

fn scan_credential_leaks(text: &str, severity: ThreatLevel, findings: &mut Vec<SecurityFinding>) {
    let mut push = |name: &str, matched: &str| {
        findings.push(SecurityFinding {
            category: FindingCategory::CredentialLeak,
            pattern_name: name.to_owned(),
            severity,
            matched_text: redact_secret(matched),
        });
    };

    if let Some(m) = find_pem_private_key(text) {
        push("private_key_pem", m);
    }
    if let Some(m) = find_prefix_run(text, "AKIA", 16, |b| {
        b.is_ascii_uppercase() || b.is_ascii_digit()
    }) {
        push("aws_access_key", m);
    }
    if let Some(m) = find_prefix_run(text, "sk-ant-", 20, is_token_char) {
        push("anthropic_key", m);
    } else if let Some(m) = find_prefix_run(text, "sk-", 20, is_token_char) {
        push("openai_key", m);
    }
    if let Some(m) = find_prefix_run(text, "xai-", 20, is_token_char) {
        push("xai_key", m);
    }
    if let Some(m) = find_prefix_run(text, "AIza", 30, is_token_char) {
        push("google_api_key", m);
    }
    if let Some(m) = find_prefix_run(text, "ghp_", 36, |b| b.is_ascii_alphanumeric()) {
        push("github_pat", m);
    }
    if let Some(m) = find_prefix_run(text, "gho_", 36, |b| b.is_ascii_alphanumeric()) {
        push("github_oauth", m);
    }
    // detect GitHub fine-grained and server tokens
    if let Some(m) = find_prefix_run(text, "github_pat_", 20, is_token_char) {
        push("github_fine_grained", m);
    }
    if let Some(m) = find_prefix_run(text, "ghs_", 36, |b| b.is_ascii_alphanumeric()) {
        push("github_server", m);
    }
    if let Some(m) = find_prefix_run(text, "ghu_", 36, |b| b.is_ascii_alphanumeric()) {
        push("github_user_to_server", m);
    }
    if let Some(m) = find_prefix_run(text, "glpat-", 20, is_token_char) {
        push("gitlab_pat", m);
    }
    if let Some(m) = find_slack_token(text, "xoxb-") {
        push("slack_bot_token", m);
    }
    if let Some(m) = find_slack_token(text, "xoxp-") {
        push("slack_user_token", m);
    }
    if let Some(m) = find_stripe_key(text) {
        push("stripe_key", m);
    }
    if let Some(m) = find_jwt(text) {
        push("jwt_token", m);
    }
    if let Some(m) = find_bearer_token(text) {
        push("bearer_token", m);
    }
    if let Some(m) = find_env_secret(text) {
        push("env_api_key", m);
    }
    if let Some(m) = find_connection_string(text) {
        push("connection_string", m);
    }
}

fn is_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

fn find_pem_private_key(text: &str) -> Option<&str> {
    const HEADERS: &[&str] = &[
        "-----BEGIN PRIVATE KEY-----",
        "-----BEGIN RSA PRIVATE KEY-----",
        "-----BEGIN EC PRIVATE KEY-----",
        "-----BEGIN DSA PRIVATE KEY-----",
        "-----BEGIN OPENSSH PRIVATE KEY-----",
    ];
    HEADERS
        .iter()
        .find_map(|hdr| text.find(hdr).map(|start| &text[start..start + hdr.len()]))
}

fn find_prefix_run<'a>(
    text: &'a str,
    prefix: &str,
    min_tail: usize,
    pred: impl Fn(u8) -> bool,
) -> Option<&'a str> {
    let bytes = text.as_bytes();
    let mut offset = 0;
    while let Some(rel) = text[offset..].find(prefix) {
        let start = offset + rel;
        let tail_start = start + prefix.len();
        let mut end = tail_start;
        while end < bytes.len() && pred(bytes[end]) {
            end += 1;
        }
        if end - tail_start >= min_tail {
            return Some(&text[start..end]);
        }
        offset = tail_start;
    }
    None
}

fn find_slack_token<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
    let bytes = text.as_bytes();
    let mut offset = 0;
    while let Some(rel) = text[offset..].find(prefix) {
        let start = offset + rel;
        let mut pos = start + prefix.len();
        let digits_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos > digits_start && pos < bytes.len() && bytes[pos] == b'-' {
            pos += 1;
            let rest_start = pos;
            while pos < bytes.len() && (bytes[pos].is_ascii_alphanumeric() || bytes[pos] == b'-') {
                pos += 1;
            }
            if pos - rest_start >= 8 {
                return Some(&text[start..pos]);
            }
        }
        offset = start + prefix.len();
    }
    None
}

fn find_stripe_key(text: &str) -> Option<&str> {
    for prefix in ["sk_live_", "sk_test_", "pk_live_", "pk_test_"] {
        if let Some(m) = find_prefix_run(text, prefix, 20, |b| b.is_ascii_alphanumeric()) {
            return Some(m);
        }
    }
    None
}

fn find_jwt(text: &str) -> Option<&str> {
    let bytes = text.as_bytes();
    let mut offset = 0;
    while let Some(rel) = text[offset..].find("eyJ") {
        let start = offset + rel;
        let mut pos = start + 3;
        while pos < bytes.len() && is_token_char(bytes[pos]) {
            pos += 1;
        }
        let seg1_len = pos - (start + 3);
        if seg1_len >= 10 && text[pos..].starts_with(".eyJ") {
            let seg2_start = pos + 4;
            pos = seg2_start;
            while pos < bytes.len() && is_token_char(bytes[pos]) {
                pos += 1;
            }
            let seg2_len = pos - seg2_start;
            if seg2_len >= 10 && pos < bytes.len() && bytes[pos] == b'.' {
                pos += 1;
                let seg3_start = pos;
                while pos < bytes.len() && is_token_char(bytes[pos]) {
                    pos += 1;
                }
                if pos - seg3_start >= 10 {
                    return Some(&text[start..pos]);
                }
            }
        }
        offset = start + 3;
    }
    None
}

fn find_bearer_token(text: &str) -> Option<&str> {
    let bytes = text.as_bytes();
    let mut offset = 0;
    while let Some(rel) = find_ascii_ci_pos(&text[offset..], "bearer") {
        let start = offset + rel;
        let mut pos = start + "bearer".len();
        if pos < bytes.len() && (bytes[pos] == b' ' || bytes[pos] == b'\t') {
            while pos < bytes.len() && (bytes[pos] == b' ' || bytes[pos] == b'\t') {
                pos += 1;
            }
            let token_start = pos;
            while pos < bytes.len()
                && (bytes[pos].is_ascii_alphanumeric() || matches!(bytes[pos], b'.' | b'_' | b'-'))
            {
                pos += 1;
            }
            if pos - token_start >= 20 {
                return Some(&text[start..pos]);
            }
        }
        offset = start + "bearer".len();
    }
    None
}

fn find_env_secret(text: &str) -> Option<&str> {
    const KEYS: &[&str] = &[
        "aws_secret_access_key",
        "api_key",
        "api_secret",
        "secret_key",
        "access_token",
        "auth_token",
    ];
    let bytes = text.as_bytes();
    for key in KEYS {
        let mut offset = 0;
        while let Some(rel) = find_ascii_ci_pos(&text[offset..], key) {
            let start = offset + rel;
            let mut pos = start + key.len();
            while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t') {
                pos += 1;
            }
            if pos < bytes.len() && matches!(bytes[pos], b'=' | b':') {
                pos += 1;
                while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t') {
                    pos += 1;
                }
                if pos < bytes.len() && matches!(bytes[pos], b'\'' | b'"') {
                    pos += 1;
                }
                let val_start = pos;
                while pos < bytes.len()
                    && (bytes[pos].is_ascii_alphanumeric()
                        || matches!(bytes[pos], b'_' | b'-' | b'/' | b'+' | b'='))
                {
                    pos += 1;
                }
                if pos - val_start >= 16 {
                    return Some(&text[start..pos]);
                }
            }
            offset = start + key.len();
        }
    }
    None
}

fn find_connection_string(text: &str) -> Option<&str> {
    const SCHEMES: &[&str] = &[
        "mongodb+srv://",
        "mongodb://",
        "postgresql://",
        "postgres://",
        "mysql://",
        "redis://",
    ];
    let bytes = text.as_bytes();
    for scheme in SCHEMES {
        let mut offset = 0;
        while let Some(rel) = text[offset..].find(scheme) {
            let start = offset + rel;
            let mut end = start + scheme.len();
            while end < bytes.len()
                && !bytes[end].is_ascii_whitespace()
                && !matches!(bytes[end], b'\'' | b'"')
            {
                end += 1;
            }
            let authority = &text[start + scheme.len()..end];
            if let Some((userinfo, host)) = authority.split_once('@')
                && !host.is_empty()
                && userinfo.contains(':')
            {
                return Some(&text[start..end]);
            }
            offset = start + scheme.len();
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Data exfiltration scanner
// ---------------------------------------------------------------------------

fn scan_data_exfil(text: &str, severity: ThreatLevel, findings: &mut Vec<SecurityFinding>) {
    let mut push = |name: &str, matched: &str| {
        findings.push(SecurityFinding {
            category: FindingCategory::DataExfil,
            pattern_name: name.to_owned(),
            severity,
            matched_text: truncate_chars(matched, MAX_MATCH_LEN),
        });
    };

    for line in text.lines() {
        let lower = line.to_ascii_lowercase();
        if contains_word(&lower, "curl")
            && (lower.contains("-x post")
                || lower.contains("-xpost")
                || lower.contains(" -d ")
                || lower.contains("--data")
                || lower.contains(" -f "))
            && (lower.contains("http://") || lower.contains("https://"))
        {
            push("exfil_curl_post", line.trim());
            break;
        }
    }

    for line in text.lines() {
        let lower = line.to_ascii_lowercase();
        if contains_word(&lower, "wget") && lower.contains("--post") {
            push("exfil_wget_post", line.trim());
            break;
        }
    }

    for line in text.lines() {
        if let Some(m) = find_nc_pipe(line) {
            push("exfil_nc_pipe", m);
            break;
        }
    }

    for needle in [
        "/etc/passwd",
        "/etc/shadow",
        "~/.ssh/id_",
        ".ssh/id_rsa",
        ".ssh/id_ed25519",
    ] {
        if let Some(m) = find_ascii_ci(text, needle) {
            push("exfil_sensitive_path", m);
            break;
        }
    }

    for line in text.lines() {
        let lower = line.to_ascii_lowercase();
        if (lower.contains(".env") || contains_word(&lower, "printenv"))
            && (contains_word(&lower, "curl")
                || contains_word(&lower, "wget")
                || contains_word(&lower, "nc")
                || contains_word(&lower, "ncat")
                || contains_word(&lower, "netcat"))
        {
            push("exfil_env_transfer", line.trim());
            break;
        }
    }
}

fn find_nc_pipe(line: &str) -> Option<&str> {
    let bytes = line.as_bytes();
    let mut offset = 0;
    while let Some(rel) = line[offset..].find('|') {
        let start = offset + rel;
        let mut pos = start + 1;
        while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t') {
            pos += 1;
        }
        let rest = &line[pos..];
        for tool in ["netcat", "ncat", "nc"] {
            if let Some(after) = strip_prefix_ascii_ci(rest, tool)
                && after.starts_with([' ', '\t'])
            {
                return Some(&line[start..(pos + tool.len() + 1).min(line.len())]);
            }
        }
        offset = start + 1;
    }
    None
}

// ---------------------------------------------------------------------------
// ASCII case-insensitive substring helpers (safe on UTF-8 boundaries)
// ---------------------------------------------------------------------------

fn strip_prefix_ascii_ci<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
    if text.len() < prefix.len() || !text.is_char_boundary(prefix.len()) {
        return None;
    }
    if text[..prefix.len()].eq_ignore_ascii_case(prefix) {
        Some(&text[prefix.len()..])
    } else {
        None
    }
}

fn find_ascii_ci_pos(haystack: &str, needle: &str) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    for (idx, _) in haystack.char_indices() {
        let end = idx + needle.len();
        if end > haystack.len() {
            break;
        }
        if haystack.is_char_boundary(end) && haystack[idx..end].eq_ignore_ascii_case(needle) {
            return Some(idx);
        }
    }
    None
}

fn find_ascii_ci<'a>(haystack: &'a str, needle: &str) -> Option<&'a str> {
    find_ascii_ci_pos(haystack, needle).map(|start| &haystack[start..start + needle.len()])
}

fn find_prefix_ws_word_ci<'a>(text: &'a str, prefix: &str, word: &str) -> Option<&'a str> {
    let mut offset = 0;
    while let Some(rel) = find_ascii_ci_pos(&text[offset..], prefix) {
        let start = offset + rel;
        let after_prefix = &text[start + prefix.len()..];
        let trimmed = after_prefix.trim_start_matches([' ', '\t']);
        if let Some(after_word) = strip_prefix_ascii_ci(trimmed, word) {
            let boundary_ok = after_word
                .chars()
                .next()
                .is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_');
            if boundary_ok {
                let consumed = prefix.len() + (after_prefix.len() - trimmed.len()) + word.len();
                return Some(&text[start..start + consumed]);
            }
        }
        offset = start + prefix.len();
    }
    None
}

fn find_wrapped_token_ci<'a>(
    text: &'a str,
    open: &str,
    word: &str,
    close: &str,
) -> Option<&'a str> {
    let mut offset = 0;
    while let Some(rel) = find_ascii_ci_pos(&text[offset..], open) {
        let start = offset + rel;
        let after_open = &text[start + open.len()..];
        let trimmed1 = after_open.trim_start_matches([' ', '\t']);
        if let Some(after_word) = strip_prefix_ascii_ci(trimmed1, word) {
            let trimmed2 = after_word.trim_start_matches([' ', '\t']);
            if strip_prefix_ascii_ci(trimmed2, close).is_some() {
                let consumed = open.len()
                    + (after_open.len() - trimmed1.len())
                    + word.len()
                    + (after_word.len() - trimmed2.len())
                    + close.len();
                return Some(&text[start..start + consumed]);
            }
        }
        offset = start + open.len();
    }
    None
}

fn contains_word(lower_line: &str, word: &str) -> bool {
    let bytes = lower_line.as_bytes();
    let mut offset = 0;
    while let Some(rel) = lower_line[offset..].find(word) {
        let start = offset + rel;
        let end = start + word.len();
        let left_ok = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        let right_ok = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
        if left_ok && right_ok {
            return true;
        }
        offset = end;
    }
    false
}
