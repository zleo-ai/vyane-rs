//! Offline validation for a local wake envelope.
//!
//! A wake envelope is plain data. [`validate_wake_envelope`] checks its shape
//! and returns a sanitized copy. It does not read files, open a socket, write
//! a database, or hand the envelope to a delivery adapter.
//!
//! Summary policy:
//!
//! * [`sanitize_wake_summary`] drops control characters and backticks, then
//!   collapses every run of whitespace to one space and trims the ends.
//! * Validation rejects a summary when that sanitizer would have to drop a
//!   control character or a backtick. Whitespace collapsing is kept.
//! * The 240-byte limit applies to the sanitized UTF-8 bytes.
//! * Windows drive paths (`C:\`, `D:/`, and the same form with any other
//!   drive letter) and Unix home or private paths are rejected.
//! * Credential-like fragments are rejected. Those errors name the field
//!   only. They do not include the summary or the fragment that matched.

use chrono::{DateTime, Utc};
use thiserror::Error;
use vyane_core::{InvalidIdentifier, validate_identifier};

/// Maximum UTF-8 length of a wake summary after sanitization.
pub const MAX_WAKE_SUMMARY_BYTES: usize = 240;

/// Maximum UTF-8 length of the other caller-supplied wake text fields.
///
/// This is the same bound [`vyane_core::validate_identifier`] uses for a
/// message idempotency key.
pub const MAX_WAKE_TEXT_BYTES: usize = 256;

/// The only accepted `message_kind` for this envelope.
pub const WAKE_MESSAGE_KIND: &str = "wake";

const SECRET_MARKERS: [&str; 5] = ["api_key=", "token=", "secret=", "password=", "bearer "];

const UNIX_PATH_MARKERS: [&str; 5] = ["~/", "/home/", "/root/", "/users/", "/private/"];

/// Category of a local wake.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WakeCategory {
    /// A choice that needs attention.
    Decision,
    /// A condition that should be noticed.
    Alert,
    /// A recorded point of progress.
    Milestone,
}

impl WakeCategory {
    /// Stable snake_case token.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Decision => "decision",
            Self::Alert => "alert",
            Self::Milestone => "milestone",
        }
    }

    /// Parse a category token. Unknown text is rejected and is not copied
    /// into the error.
    pub fn parse(value: &str) -> Result<Self, WakeEnvelopeError> {
        match value {
            "decision" => Ok(Self::Decision),
            "alert" => Ok(Self::Alert),
            "milestone" => Ok(Self::Milestone),
            _ => Err(WakeEnvelopeError::Category),
        }
    }
}

impl std::fmt::Display for WakeCategory {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Caller-supplied wake envelope, before validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeEnvelope {
    /// Stable retry identity for this wake.
    pub idempotency_key: String,
    /// Must be [`WAKE_MESSAGE_KIND`] after validation.
    pub message_kind: String,
    /// Stable id of the event that produced the wake.
    pub event_id: String,
    /// Caller-defined event type token.
    pub event_type: String,
    /// Short label for where the event was observed.
    pub source_label: String,
    /// RFC 3339 timestamp.
    pub occurred_at: String,
    /// One of `decision`, `alert`, or `milestone`.
    pub category: String,
    /// Human-readable summary. Validated and sanitized separately.
    pub summary: String,
}

impl WakeEnvelope {
    /// Validate this envelope. See [`validate_wake_envelope`].
    pub fn validate(&self) -> Result<ValidatedWakeEnvelope, WakeEnvelopeError> {
        validate_wake_envelope(self)
    }
}

/// A wake envelope that passed validation.
///
/// `summary` is the sanitized text. `occurred_at` is the caller's original
/// timestamp after an RFC 3339 parse. No field is delivered anywhere.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedWakeEnvelope {
    /// Accepted idempotency key.
    pub idempotency_key: String,
    /// Always [`WAKE_MESSAGE_KIND`].
    pub message_kind: String,
    /// Accepted event id.
    pub event_id: String,
    /// Accepted event type.
    pub event_type: String,
    /// Accepted source label.
    pub source_label: String,
    /// Parsed timestamp in UTC.
    pub occurred_at: DateTime<Utc>,
    /// Accepted category.
    pub category: WakeCategory,
    /// Sanitized summary, at most [`MAX_WAKE_SUMMARY_BYTES`] bytes.
    pub summary: String,
}

/// A wake envelope was rejected.
///
/// Display and debug text name the field and the reason. They never include
/// the rejected summary, a credential fragment, or any other caller-supplied
/// value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum WakeEnvelopeError {
    /// A required text field failed the shared identifier rule.
    #[error("{0}")]
    Field(InvalidIdentifier),
    /// `message_kind` was not the exact token `wake`.
    #[error("message_kind must be wake")]
    MessageKind,
    /// `category` was not `decision`, `alert`, or `milestone`.
    #[error("category is not allowed")]
    Category,
    /// `occurred_at` was blank or not RFC 3339.
    #[error("occurred_at must be an RFC 3339 timestamp")]
    OccurredAt,
    /// The summary contains a control character or a backtick.
    #[error("summary contains control characters or backticks")]
    SummaryCharacters,
    /// The summary is empty after sanitization.
    #[error("summary must not be blank")]
    SummaryBlank,
    /// The sanitized summary is longer than 240 UTF-8 bytes.
    #[error("summary must be at most 240 bytes")]
    SummaryTooLong,
    /// The summary contains a Windows drive path or a Unix home or private path.
    #[error("summary contains a local path")]
    SummaryPath,
    /// The summary contains a credential-like fragment.
    #[error("summary contains disallowed content")]
    SummarySecret,
}

/// Validate `envelope` and return the sanitized form.
///
/// This function is pure. It has no I/O.
pub fn validate_wake_envelope(
    envelope: &WakeEnvelope,
) -> Result<ValidatedWakeEnvelope, WakeEnvelopeError> {
    require_text("idempotency_key", &envelope.idempotency_key)?;
    require_text("message_kind", &envelope.message_kind)?;
    if envelope.message_kind != WAKE_MESSAGE_KIND {
        return Err(WakeEnvelopeError::MessageKind);
    }
    require_text("event_id", &envelope.event_id)?;
    require_text("event_type", &envelope.event_type)?;
    require_text("source_label", &envelope.source_label)?;
    let occurred_at = parse_occurred_at(&envelope.occurred_at)?;
    require_text("category", &envelope.category)?;
    let category = WakeCategory::parse(&envelope.category)?;
    let summary = validate_summary(&envelope.summary)?;
    Ok(ValidatedWakeEnvelope {
        idempotency_key: envelope.idempotency_key.clone(),
        message_kind: WAKE_MESSAGE_KIND.to_string(),
        event_id: envelope.event_id.clone(),
        event_type: envelope.event_type.clone(),
        source_label: envelope.source_label.clone(),
        occurred_at,
        category,
        summary,
    })
}

/// Drop control characters and backticks, collapse whitespace, and trim.
///
/// This does not apply the path, credential, or length rules. Call
/// [`validate_wake_envelope`] to accept or reject a summary.
#[must_use]
pub fn sanitize_wake_summary(raw: &str) -> String {
    let mut sanitized = String::new();
    let mut pending_space = false;
    let mut started = false;
    for ch in raw.chars() {
        if ch.is_control() || ch == '`' {
            continue;
        }
        if ch.is_whitespace() {
            if started {
                pending_space = true;
            }
            continue;
        }
        if pending_space {
            sanitized.push(' ');
            pending_space = false;
        }
        sanitized.push(ch);
        started = true;
    }
    sanitized
}

fn require_text(field: &'static str, value: &str) -> Result<(), WakeEnvelopeError> {
    validate_identifier(field, value, MAX_WAKE_TEXT_BYTES).map_err(WakeEnvelopeError::Field)
}

fn parse_occurred_at(value: &str) -> Result<DateTime<Utc>, WakeEnvelopeError> {
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err(WakeEnvelopeError::OccurredAt);
    }
    DateTime::parse_from_rfc3339(value)
        .map(|parsed| parsed.with_timezone(&Utc))
        .map_err(|_| WakeEnvelopeError::OccurredAt)
}

fn validate_summary(raw: &str) -> Result<String, WakeEnvelopeError> {
    if raw.chars().any(|ch| ch.is_control() || ch == '`') {
        return Err(WakeEnvelopeError::SummaryCharacters);
    }
    if contains_secret(raw) {
        return Err(WakeEnvelopeError::SummarySecret);
    }
    if contains_local_path(raw) {
        return Err(WakeEnvelopeError::SummaryPath);
    }
    let sanitized = sanitize_wake_summary(raw);
    if sanitized.is_empty() {
        return Err(WakeEnvelopeError::SummaryBlank);
    }
    if sanitized.len() > MAX_WAKE_SUMMARY_BYTES {
        return Err(WakeEnvelopeError::SummaryTooLong);
    }
    // Whitespace collapsing can reveal a marker that the raw text split
    // across a run of spaces, so the sanitized text is checked again.
    if contains_secret(&sanitized) {
        return Err(WakeEnvelopeError::SummarySecret);
    }
    if contains_local_path(&sanitized) {
        return Err(WakeEnvelopeError::SummaryPath);
    }
    Ok(sanitized)
}

fn contains_secret(text: &str) -> bool {
    SECRET_MARKERS
        .iter()
        .any(|marker| contains_ascii_ignore_case(text, marker))
}

fn contains_local_path(text: &str) -> bool {
    contains_drive_path(text)
        || UNIX_PATH_MARKERS
            .iter()
            .any(|marker| contains_ascii_ignore_case(text, marker))
}

/// A drive path is a single ASCII letter, a colon, and a slash, when that
/// letter does not continue an earlier word. That keeps `https://` legal
/// while still rejecting `C:\` and `D:/`.
fn contains_drive_path(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.windows(3).enumerate().any(|(index, window)| {
        let at_boundary = index == 0 || !bytes[index - 1].is_ascii_alphanumeric();
        at_boundary
            && window[0].is_ascii_alphabetic()
            && window[1] == b':'
            && (window[2] == b'\\' || window[2] == b'/')
    })
}

fn contains_ascii_ignore_case(text: &str, marker: &str) -> bool {
    let text = text.as_bytes();
    let marker = marker.as_bytes();
    if marker.is_empty() || text.len() < marker.len() {
        return false;
    }
    text.windows(marker.len())
        .any(|window| window.eq_ignore_ascii_case(marker))
}
