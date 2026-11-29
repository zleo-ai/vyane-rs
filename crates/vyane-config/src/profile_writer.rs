//! Atomic, version-checked writes to a trusted TOML profile configuration file.
//!
//! Safety guarantees:
//! * **Optimistic concurrency**: callers read a 64-char SHA-256 hex version
//!   via [`profile_config_version`] and pass it as
//!   [`ProfileEdit::expected_version`]. A stale version fails with
//!   [`ProfileWriteError::Conflict`] before modifying anything.
//! * **Symlink discipline**: symlinks are refused with
//!   [`ProfileWriteError::UntrustedSymlink`] unless `trusted_roots` explicitly
//!   contains an ancestor of the canonical target; when trusted, the target is
//!   resolved once up front so backups and atomic replacements happen beside
//!   the real file without detaching the link.
//! * **Private backup + atomic publish**: writes a private backup copy
//!   (`<file>.bak-<nanos>-<seq>`), stages the validated replacement in a
//!   private sibling temp file, publishes atomically via
//!   [`vyane_core::securefile::replace`], and calls
//!   [`vyane_core::securefile::fsync_directory`].
//!
//! This module stands alone and is not wired into `vyane-service` or the CLI.

use std::io::{ErrorKind as IoErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use vyane_core::securefile::{
    OpenFlags, PRIVATE_FILE_MODE, fsync_directory, make_private, open_nofollow, replace,
};

/// Maximum Unicode scalar values allowed in a model identifier.
pub const MAX_MODEL_LEN: usize = 200;

/// Maximum Unicode scalar values allowed in a profile description.
pub const MAX_DESCRIPTION_LEN: usize = 2000;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Errors returned by [`profile_config_version`], [`apply_profile_edit`], and
/// starter config file writing.
#[derive(Debug, Error)]
pub enum ProfileWriteError {
    #[error("profile config not found: {0}")]
    NotFound(String),
    #[error("invalid profile edit: {0}")]
    Validation(String),
    #[error("profile config conflict: {0}")]
    Conflict(String),
    #[error("untrusted symlink: {0}")]
    UntrustedSymlink(String),
    #[error("profile config I/O error: {0}")]
    Io(String),
}

/// Scoped edit applied to one `[profiles.<name>]` table in a TOML config file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileEdit {
    pub profile: String,
    pub model: Option<String>,
    pub models: Option<Vec<String>>,
    pub description: Option<String>,
    pub expected_version: Option<String>,
}

/// Summary of a completed [`apply_profile_edit`] write.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileEditOutcome {
    pub resolved_path: PathBuf,
    pub backup_path: PathBuf,
    pub previous_version: String,
    pub new_version: String,
}

/// Compute the lowercase 64-hex SHA-256 content version of `path`.
///
/// Refuses symlinks unless `trusted_roots` explicitly includes an ancestor of
/// the canonical target.
pub fn profile_config_version(
    path: &Path,
    trusted_roots: Option<&[PathBuf]>,
) -> Result<String, ProfileWriteError> {
    let resolved = resolve_target_path(path, trusted_roots)?;
    let bytes = std::fs::read(&resolved)
        .map_err(|err| ProfileWriteError::Io(format!("read {}: {err}", resolved.display())))?;
    Ok(sha256_hex(&bytes))
}

/// Normalize a default `model` and optional `models` roster: trims whitespace,
/// drops blanks, deduplicates preserving insertion order, and promotes the
/// first entry as the deterministic default.
#[must_use]
pub fn normalize_provider_models(
    model: Option<&str>,
    models: Option<&[String]>,
) -> (String, Vec<String>) {
    let mut ordered: Vec<String> = Vec::new();
    let mut push_unique = |raw: &str| {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && !ordered.iter().any(|existing| existing == trimmed) {
            ordered.push(trimmed.to_owned());
        }
    };

    if let Some(m) = model {
        push_unique(m);
    }
    if let Some(list) = models {
        for item in list {
            push_unique(item);
        }
    }

    match ordered.first() {
        Some(first) => (first.clone(), ordered),
        None => (String::new(), Vec::new()),
    }
}

/// Apply `edit` atomically to `[profiles.<profile>]` in `path`.
pub fn apply_profile_edit(
    path: &Path,
    edit: &ProfileEdit,
    trusted_roots: Option<&[PathBuf]>,
) -> Result<ProfileEditOutcome, ProfileWriteError> {
    let profile_name = edit.profile.trim();
    if profile_name.is_empty() || contains_control_chars(profile_name) {
        return Err(ProfileWriteError::Validation(
            "profile name must be non-empty and free of control characters".to_owned(),
        ));
    }
    if edit.model.is_none() && edit.models.is_none() && edit.description.is_none() {
        return Err(ProfileWriteError::Validation(
            "at least one of model, models, or description must be provided".to_owned(),
        ));
    }

    let validated_model = edit
        .model
        .as_deref()
        .map(|raw| validate_model_name(raw, "model"))
        .transpose()?;
    let validated_models = match edit.models.as_deref() {
        Some(items) => {
            if items.is_empty() {
                return Err(ProfileWriteError::Validation(
                    "models list must not be empty when provided".to_owned(),
                ));
            }
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(validate_model_name(item, "models entry")?);
            }
            Some(out)
        }
        None => None,
    };
    let validated_description = edit
        .description
        .as_deref()
        .map(validate_description)
        .transpose()?;

    let resolved = resolve_target_path(path, trusted_roots)?;
    let original_bytes = std::fs::read(&resolved)
        .map_err(|err| ProfileWriteError::Io(format!("read {}: {err}", resolved.display())))?;
    let previous_version = sha256_hex(&original_bytes);

    if let Some(expected) = edit.expected_version.as_deref()
        && expected != previous_version
    {
        return Err(ProfileWriteError::Conflict(format!(
            "expected version {expected}, found {previous_version}"
        )));
    }

    let original_text = std::str::from_utf8(&original_bytes)
        .map_err(|err| ProfileWriteError::Validation(format!("config is not UTF-8: {err}")))?;
    let mut doc: toml::Value = toml::from_str(original_text)
        .map_err(|err| ProfileWriteError::Validation(format!("invalid TOML config: {err}")))?;

    let profile_table = doc
        .as_table_mut()
        .and_then(|root| root.get_mut("profiles"))
        .and_then(toml::Value::as_table_mut)
        .and_then(|profiles| profiles.get_mut(profile_name))
        .and_then(toml::Value::as_table_mut)
        .ok_or_else(|| ProfileWriteError::NotFound(format!("unknown profile `{profile_name}`")))?;

    if let Some(desc) = validated_description {
        profile_table.insert("description".to_owned(), toml::Value::String(desc));
    }

    if validated_model.is_some() || validated_models.is_some() {
        let (default_model, normalized_models) =
            normalize_provider_models(validated_model.as_deref(), validated_models.as_deref());
        profile_table.insert("model".to_owned(), toml::Value::String(default_model));
        if validated_models.is_some() {
            profile_table.insert(
                "models".to_owned(),
                toml::Value::Array(
                    normalized_models
                        .into_iter()
                        .map(toml::Value::String)
                        .collect(),
                ),
            );
        }
    }

    let rendered = toml::to_string_pretty(&doc)
        .map_err(|err| ProfileWriteError::Io(format!("serialize TOML config: {err}")))?;
    // Verify the serialized output parses cleanly before writing.
    let _: toml::Value = toml::from_str(&rendered)
        .map_err(|err| ProfileWriteError::Io(format!("re-parse serialized TOML config: {err}")))?;
    let new_bytes = rendered.as_bytes();
    let new_version = sha256_hex(new_bytes);

    let parent = resolved
        .parent()
        .ok_or_else(|| ProfileWriteError::Io(format!("{} has no parent", resolved.display())))?;
    let file_name = resolved
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            ProfileWriteError::Io(format!("{} has non-UTF-8 filename", resolved.display()))
        })?;

    let backup_path = next_backup_path(parent, file_name);
    write_new_private_file(&backup_path, &original_bytes)?;
    publish_private_atomic(parent, file_name, &resolved, new_bytes)?;

    Ok(ProfileEditOutcome {
        resolved_path: resolved,
        backup_path,
        previous_version,
        new_version,
    })
}

pub(crate) fn write_new_private_file(path: &Path, bytes: &[u8]) -> Result<(), ProfileWriteError> {
    let mut file = open_nofollow(
        path,
        OpenFlags::WRONLY | OpenFlags::CREAT | OpenFlags::EXCL,
        PRIVATE_FILE_MODE,
    )
    .map_err(|err| ProfileWriteError::Io(format!("create {}: {err}", path.display())))?;

    let write_res = (|| -> Result<(), ProfileWriteError> {
        make_private(path, Some(PRIVATE_FILE_MODE))
            .map_err(|err| ProfileWriteError::Io(format!("restrict {}: {err}", path.display())))?;
        file.write_all(bytes)
            .map_err(|err| ProfileWriteError::Io(format!("write {}: {err}", path.display())))?;
        file.sync_all()
            .map_err(|err| ProfileWriteError::Io(format!("sync {}: {err}", path.display())))?;
        Ok(())
    })();

    drop(file);
    if write_res.is_err() {
        let _ = std::fs::remove_file(path);
    }
    write_res
}

pub(crate) fn publish_private_atomic(
    parent: &Path,
    file_name: &str,
    dest: &Path,
    bytes: &[u8],
) -> Result<(), ProfileWriteError> {
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".{file_name}.{}.{seq}.tmp", std::process::id()));
    write_new_private_file(&tmp_path, bytes)?;
    if let Err(err) = replace(&tmp_path, dest) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(ProfileWriteError::Io(format!(
            "replace {}: {err}",
            dest.display()
        )));
    }
    fsync_directory(parent)
        .map_err(|err| ProfileWriteError::Io(format!("fsync {}: {err}", parent.display())))?;
    Ok(())
}

fn next_backup_path(parent: &Path, file_name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    parent.join(format!("{file_name}.bak-{nanos}-{seq}"))
}

fn resolve_target_path(
    path: &Path,
    trusted_roots: Option<&[PathBuf]>,
) -> Result<PathBuf, ProfileWriteError> {
    let leaf_meta = std::fs::symlink_metadata(path).map_err(|err| match err.kind() {
        IoErrorKind::NotFound => ProfileWriteError::NotFound(path.display().to_string()),
        _ => ProfileWriteError::Io(format!("stat {}: {err}", path.display())),
    })?;

    if leaf_meta.file_type().is_symlink() {
        let canonical = std::fs::canonicalize(path).map_err(|err| match err.kind() {
            IoErrorKind::NotFound => {
                ProfileWriteError::NotFound(format!("dangling symlink {}", path.display()))
            }
            _ => ProfileWriteError::Io(format!("resolve symlink {}: {err}", path.display())),
        })?;
        if !canonical.is_file() {
            return Err(ProfileWriteError::NotFound(format!(
                "{} does not resolve to a regular file",
                path.display()
            )));
        }
        let Some(roots) = trusted_roots else {
            return Err(ProfileWriteError::UntrustedSymlink(format!(
                "{} is a symlink and no trusted_roots were provided",
                path.display()
            )));
        };
        let mut matched_root = false;
        for root in roots {
            if let Ok(canon_root) = std::fs::canonicalize(root)
                && (canonical == canon_root || canonical.starts_with(&canon_root))
            {
                matched_root = true;
                break;
            }
        }
        if !matched_root {
            return Err(ProfileWriteError::UntrustedSymlink(format!(
                "{} resolves outside trusted roots",
                path.display()
            )));
        }
        return Ok(canonical);
    }

    // Also verify no-follow via `securefile::open_nofollow` so Windows
    // junctions/reparse links cannot slip past `symlink_metadata`.
    match open_nofollow(path, OpenFlags::RDONLY, 0) {
        Ok(_file) => {}
        Err(err) => {
            if err.io_kind() == Some(IoErrorKind::NotFound) {
                return Err(ProfileWriteError::NotFound(path.display().to_string()));
            }
            if err
                .to_string()
                .to_ascii_lowercase()
                .contains("symbolic link")
            {
                return Err(ProfileWriteError::UntrustedSymlink(format!(
                    "{} rejected by open_nofollow: {err}",
                    path.display()
                )));
            }
            return Err(ProfileWriteError::Io(format!(
                "open {}: {err}",
                path.display()
            )));
        }
    }

    if !leaf_meta.file_type().is_file() {
        return Err(ProfileWriteError::NotFound(format!(
            "{} is not a regular file",
            path.display()
        )));
    }
    Ok(path.to_path_buf())
}

fn validate_model_name(raw: &str, location: &str) -> Result<String, ProfileWriteError> {
    if contains_control_chars(raw) {
        return Err(ProfileWriteError::Validation(format!(
            "{location} must not contain control characters or newlines"
        )));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ProfileWriteError::Validation(format!(
            "{location} must be a non-empty model name"
        )));
    }
    if trimmed.chars().count() > MAX_MODEL_LEN {
        return Err(ProfileWriteError::Validation(format!(
            "{location} must be at most {MAX_MODEL_LEN} characters"
        )));
    }
    Ok(trimmed.to_owned())
}

fn validate_description(raw: &str) -> Result<String, ProfileWriteError> {
    if contains_control_chars(raw) {
        return Err(ProfileWriteError::Validation(
            "description must not contain control characters or newlines".to_owned(),
        ));
    }
    if raw.chars().count() > MAX_DESCRIPTION_LEN {
        return Err(ProfileWriteError::Validation(format!(
            "description must be at most {MAX_DESCRIPTION_LEN} characters"
        )));
    }
    Ok(raw.to_owned())
}

fn contains_control_chars(s: &str) -> bool {
    s.chars().any(|ch| ch < '\x20' || ch == '\x7f')
}

/// Pure-Rust FIPS-180-4 SHA-256 returning a lowercase 64-hex digest.
#[must_use]
pub(crate) fn sha256_hex(input: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a_2f98,
        0x7137_4491,
        0xb5c0_fbcf,
        0xe9b5_dba5,
        0x3956_c25b,
        0x59f1_11f1,
        0x923f_82a4,
        0xab1c_5ed5,
        0xd807_aa98,
        0x1283_5b01,
        0x2431_85be,
        0x550c_7dc3,
        0x72be_5d74,
        0x80de_b1fe,
        0x9bdc_06a7,
        0xc19b_f174,
        0xe49b_69c1,
        0xefbe_4786,
        0x0fc1_9dc6,
        0x240c_a1cc,
        0x2de9_2c6f,
        0x4a74_84aa,
        0x5cb0_a9dc,
        0x76f9_88da,
        0x983e_5152,
        0xa831_c66d,
        0xb003_27c8,
        0xbf59_7fc7,
        0xc6e0_0bf3,
        0xd5a7_9147,
        0x06ca_6351,
        0x1429_2967,
        0x27b7_0a85,
        0x2e1b_2138,
        0x4d2c_6dfc,
        0x5338_0d13,
        0x650a_7354,
        0x766a_0abb,
        0x81c2_c92e,
        0x9272_2c85,
        0xa2bf_e8a1,
        0xa81a_664b,
        0xc24b_8b70,
        0xc76c_51a3,
        0xd192_e819,
        0xd699_0624,
        0xf40e_3585,
        0x106a_a070,
        0x19a4_c116,
        0x1e37_6c08,
        0x2748_774c,
        0x34b0_bcb5,
        0x391c_0cb3,
        0x4ed8_aa4a,
        0x5b9c_ca4f,
        0x682e_6ff3,
        0x748f_82ee,
        0x78a5_636f,
        0x84c8_7814,
        0x8cc7_0208,
        0x90be_fffa,
        0xa450_6ceb,
        0xbef9_a3f7,
        0xc671_78f2,
    ];

    let mut state: [u32; 8] = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];

    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(input.len() + 72);
    padded.extend_from_slice(input);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for block_start in (0..padded.len()).step_by(64) {
        let chunk = &padded[block_start..block_start + 64];
        let mut w = [0u32; 64];
        for (i, slot) in w.iter_mut().enumerate().take(16) {
            let off = i * 4;
            *slot =
                u32::from_be_bytes([chunk[off], chunk[off + 1], chunk[off + 2], chunk[off + 3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = state;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
        state[4] = state[4].wrapping_add(e);
        state[5] = state[5].wrapping_add(f);
        state[6] = state[6].wrapping_add(g);
        state[7] = state[7].wrapping_add(h);
    }

    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for word in state {
        for byte in word.to_be_bytes() {
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
    }
    out
}
