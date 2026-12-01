//! Accept or reject an adapter resume handle.
//!
//! The check classifies one string. It does not resume a session, store a
//! checkpoint, persist an approval, or build a command line.

/// Why a resume handle was rejected. The handle text is never retained.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ResumeHandleError {
    /// The text starts with `-`, or it is outside the 1-256 character
    /// adapter alphabet.
    #[error(
        "resume handle must be 1-256 characters of letters, digits, '.', '_', ':', or '-', and must not start with '-'"
    )]
    NotAdapterHandle,
    /// A Cursor harness was named, and the handle is not a hyphenated UUID.
    #[error("cursor resume handle must be a hyphenated UUID")]
    CursorNotUuid,
}

/// Return the trimmed resume handle, or an error when the text is rejected.
///
/// An empty or all-whitespace `session_id` returns an empty string. Any other
/// value must match `^[A-Za-z0-9._:][A-Za-z0-9._:-]{0,255}$`. A value that
/// starts with `-` is rejected. When `harness` is `cursor`, `cursor-cli`, or
/// `cursor-agent` (ASCII case-insensitive, surrounding whitespace ignored),
/// the handle must also be a hyphenated UUID (`8-4-4-4-12` hex digits). Any
/// other harness accepts a non-UUID token that matches the adapter grammar,
/// such as `sess-42` or `thread-01ab`.
///
/// Pass an empty `harness` when the caller has no harness name.
pub fn assert_resume_handle<'a>(
    session_id: &'a str,
    harness: &str,
) -> Result<&'a str, ResumeHandleError> {
    let handle = session_id.trim();
    if handle.is_empty() {
        return Ok(handle);
    }
    if handle.starts_with('-') || !is_adapter_handle(handle) {
        return Err(ResumeHandleError::NotAdapterHandle);
    }
    if is_cursor_harness(harness) && !is_hyphenated_uuid(handle) {
        return Err(ResumeHandleError::CursorNotUuid);
    }
    Ok(handle)
}

fn is_adapter_handle(handle: &str) -> bool {
    let mut chars = handle.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !is_adapter_first(first) {
        return false;
    }
    // The first character is already accepted, so 255 further characters
    // make a 256-character handle. One more is over the bound.
    chars
        .enumerate()
        .all(|(index, ch)| index < 255 && is_adapter_rest(ch))
}

fn is_adapter_first(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | ':')
}

fn is_adapter_rest(ch: char) -> bool {
    is_adapter_first(ch) || ch == '-'
}

/// `cursor`, `cursor-cli`, and `cursor-agent`, ignoring ASCII case and
/// surrounding whitespace.
fn is_cursor_harness(harness: &str) -> bool {
    let harness = harness.trim();
    harness.eq_ignore_ascii_case("cursor")
        || harness.eq_ignore_ascii_case("cursor-cli")
        || harness.eq_ignore_ascii_case("cursor-agent")
}

/// Hyphenated 8-4-4-4-12 hexadecimal text.
///
/// Other UUID spellings are not resume handles, so this does not use a
/// general UUID parser.
fn is_hyphenated_uuid(handle: &str) -> bool {
    let bytes = handle.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (index, byte) in bytes.iter().copied().enumerate() {
        if matches!(index, 8 | 13 | 18 | 23) {
            if byte != b'-' {
                return false;
            }
        } else if !byte.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}
