//! Read bounded `AGENTS.md` project instructions.
//!
//! [`collect_agents_md`] walks from a working directory toward the filesystem
//! root and returns the files it kept, outermost first.
//! [`build_agents_md_context`] renders those files as one text block, or an
//! empty string when none qualify.
//!
//! Discovery only reads file bytes. It does not execute file contents. A
//! missing or unreadable file is skipped. No harness adapter calls this module.

use std::collections::HashSet;
use std::fs;
use std::io::Read;
use std::path::{Component, Path, PathBuf};

/// File name discovered in each walked directory.
pub const AGENTS_FILENAME: &str = "AGENTS.md";

/// Maximum number of directories visited, including the working directory.
pub const DEFAULT_MAX_LEVELS: usize = 8;

/// Maximum bytes kept from one file, including a truncation marker.
pub const SINGLE_FILE_LIMIT_BYTES: usize = 64 * 1024;

/// Maximum bytes kept across every file in one collection.
pub const TOTAL_LIMIT_BYTES: usize = 256 * 1024;

/// Replaces the tail of a truncated file when the byte budget can hold it.
const TRUNCATION_MARKER: &[u8] = b"\n\n[AGENTS.md content truncated]\n";

const INTRO: &str = concat!(
    "These project instructions were collected by walking from the working ",
    "directory upward. Files are ordered from outermost/root-most to ",
    "nearest-to-workdir; later sections are more local and may add to or ",
    "override earlier sections."
);

/// Collect `AGENTS.md` files from `workdir` upward.
///
/// Each item is the file path and the bytes kept from that file, decoded as
/// UTF-8 with invalid sequences replaced. The first item is the outermost
/// file. The last item is the file nearest `workdir`.
///
/// The walk visits at most [`DEFAULT_MAX_LEVELS`] directories. It stops at
/// `stop_root` when that directory is an ancestor of `workdir`, at the
/// current user's home directory, or at the filesystem root. When `stop_root`
/// is set and the resolved `workdir` is outside it, the result is empty.
///
/// A directory or other non-file named [`AGENTS_FILENAME`] is skipped. Bytes
/// are counted from `workdir` upward, so a tight [`TOTAL_LIMIT_BYTES`] budget
/// keeps nearer files. A file that does not fit in the remaining budget is
/// truncated instead of dropped. The truncation marker is
/// `[AGENTS.md content truncated]` when the remaining budget is longer than
/// the marker, and the kept files are then reversed into outermost-first order.
#[must_use]
pub fn collect_agents_md(workdir: &Path, stop_root: Option<&Path>) -> Vec<(PathBuf, String)> {
    let start = resolve_path(workdir);
    let stop = stop_root.map(resolve_path);
    if let Some(stop) = stop.as_ref()
        && !is_relative_to(&start, stop)
    {
        return Vec::new();
    }

    let home = home_dir();
    let boundary = effective_boundary(&start, stop.as_deref(), home.as_deref());
    let dirs = walk_candidate_dirs(&start, stop.as_deref(), home.as_deref());

    let mut nearest_first = Vec::new();
    let mut total_bytes = 0usize;
    for directory in dirs {
        let candidate = directory.join(AGENTS_FILENAME);
        if !is_safe_candidate(&candidate, &boundary) {
            continue;
        }
        let remaining = TOTAL_LIMIT_BYTES.saturating_sub(total_bytes);
        if remaining == 0 {
            break;
        }
        let Some((content, byte_count)) = read_limited(&candidate, remaining) else {
            continue;
        };
        nearest_first.push((candidate, content));
        total_bytes = total_bytes.saturating_add(byte_count);
    }
    nearest_first.reverse();
    nearest_first
}

/// Render collected project instructions, or `""` when nothing qualifies.
///
/// The block starts with a short heading, then one section per file from
/// outermost to nearest. An empty result means the caller can leave an
/// existing prompt unchanged.
#[must_use]
pub fn build_agents_md_context(workdir: &Path, stop_root: Option<&Path>) -> String {
    let entries = collect_agents_md(workdir, stop_root);
    if entries.is_empty() {
        return String::new();
    }

    let mut block = String::new();
    block.push_str("## AGENTS.md project instructions\n\n");
    block.push_str(INTRO);
    block.push_str("\n\n");
    for (path, content) in entries {
        let shown = path.display().to_string();
        block.push_str("--- BEGIN AGENTS.md: ");
        block.push_str(&shown);
        block.push_str(" ---\n");
        block.push_str(content.trim_end());
        block.push_str("\n--- END AGENTS.md: ");
        block.push_str(&shown);
        block.push_str(" ---\n\n");
    }
    let mut rendered = block.trim_end().to_owned();
    rendered.push('\n');
    rendered
}

fn walk_candidate_dirs(start: &Path, stop: Option<&Path>, home: Option<&Path>) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    let mut current = start.to_path_buf();
    for _ in 0..DEFAULT_MAX_LEVELS {
        dirs.push(current.clone());
        let at_stop = stop.is_some_and(|stop| paths_equal(&current, stop));
        let at_home = home.is_some_and(|home| paths_equal(&current, home));
        if at_stop || at_home || is_filesystem_root(&current) {
            break;
        }
        match current.parent() {
            Some(parent) => current = parent.to_path_buf(),
            None => break,
        }
    }
    dirs
}

fn effective_boundary(start: &Path, stop: Option<&Path>, home: Option<&Path>) -> PathBuf {
    if let Some(stop) = stop {
        return stop.to_path_buf();
    }
    if let Some(home) = home
        && is_relative_to(start, home)
    {
        return home.to_path_buf();
    }
    let anchor = anchor_of(start);
    if anchor.as_os_str().is_empty() {
        return start.to_path_buf();
    }
    resolve_path(&anchor)
}

fn is_safe_candidate(candidate: &Path, boundary: &Path) -> bool {
    let Ok(meta) = fs::metadata(candidate) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    let mut seen = HashSet::new();
    let resolved = strip_extended(resolve_components(candidate, &mut seen));
    is_relative_to(&resolved, boundary)
}

fn read_limited(path: &Path, total_remaining: usize) -> Option<(String, usize)> {
    let budget = SINGLE_FILE_LIMIT_BYTES.min(total_remaining);
    if budget == 0 {
        return None;
    }
    let mut file = fs::File::open(path).ok()?;
    let mut buffer = vec![0_u8; budget + 1];
    let mut filled = 0usize;
    while filled < buffer.len() {
        match file.read(&mut buffer[filled..]) {
            Ok(0) => break,
            Ok(count) => filled += count,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    }
    let truncated = filled > budget;
    let mut raw = buffer[..filled.min(budget)].to_vec();
    if truncated && budget > TRUNCATION_MARKER.len() {
        let keep = budget - TRUNCATION_MARKER.len();
        raw.truncate(keep);
        raw.extend_from_slice(TRUNCATION_MARKER);
    }
    let byte_count = raw.len();
    let text = String::from_utf8_lossy(&raw).into_owned();
    Some((text, byte_count))
}

fn resolve_path(path: &Path) -> PathBuf {
    let expanded = expand_path(path);
    let absolute = std::path::absolute(&expanded).unwrap_or(expanded);
    let mut seen = HashSet::new();
    strip_extended(resolve_components(&absolute, &mut seen))
}

fn resolve_components(path: &Path, seen: &mut HashSet<PathBuf>) -> PathBuf {
    let mut resolved = anchor_of(path);
    let mut missing = false;
    for component in path.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => {}
            Component::CurDir => {}
            Component::ParentDir => {
                if !is_filesystem_root(&resolved) {
                    resolved.pop();
                }
                missing = !resolved.exists();
            }
            Component::Normal(name) => {
                if missing {
                    resolved.push(name);
                    continue;
                }
                let next = resolved.join(name);
                match fs::symlink_metadata(&next) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        if !seen.insert(next.clone()) {
                            resolved = next;
                            missing = true;
                            continue;
                        }
                        match fs::read_link(&next) {
                            Ok(target) => {
                                let target = strip_extended(target);
                                let combined = if target.is_absolute() {
                                    target
                                } else {
                                    resolved.join(target)
                                };
                                resolved = resolve_components(&combined, seen);
                                missing = !resolved.exists();
                            }
                            Err(_) => {
                                resolved = next;
                                missing = true;
                            }
                        }
                    }
                    Ok(_) => resolved = next,
                    Err(_) => {
                        resolved = next;
                        missing = true;
                    }
                }
            }
        }
    }
    resolved
}

fn expand_path(path: &Path) -> PathBuf {
    let expanded_user = expand_user(path);
    let Some(text) = expanded_user.to_str() else {
        return expanded_user;
    };
    if !needs_var_expansion(text) {
        return expanded_user;
    }
    PathBuf::from(expand_vars(text))
}

fn needs_var_expansion(text: &str) -> bool {
    text.contains('$') || windows_percent(text)
}

#[cfg(windows)]
fn windows_percent(text: &str) -> bool {
    text.contains('%')
}

#[cfg(not(windows))]
fn windows_percent(_text: &str) -> bool {
    false
}

fn expand_user(path: &Path) -> PathBuf {
    let mut components = path.components();
    let Some(Component::Normal(name)) = components.next() else {
        return path.to_path_buf();
    };
    if name != "~" {
        return path.to_path_buf();
    }
    let Some(home) = home_dir_raw() else {
        return path.to_path_buf();
    };
    if home.as_os_str().is_empty() {
        return path.to_path_buf();
    }
    let mut expanded = home;
    expanded.push(components.as_path());
    expanded
}

fn expand_vars(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] == b'$'
            && let Some((value, consumed)) = expand_dollar(bytes, index)
        {
            out.push_str(&value);
            index += consumed;
            continue;
        }
        if let Some((value, consumed)) = expand_windows_percent(bytes, index) {
            out.push_str(&value);
            index += consumed;
            continue;
        }
        let Some(ch) = text[index..].chars().next() else {
            break;
        };
        out.push(ch);
        index += ch.len_utf8();
    }
    out
}

fn expand_dollar(bytes: &[u8], index: usize) -> Option<(String, usize)> {
    let rest = bytes.get(index + 1..)?;
    if rest.first() == Some(&b'{') {
        let body = rest.get(1..)?;
        let end = body.iter().position(|byte| *byte == b'}')?;
        let name = std::str::from_utf8(body.get(..end)?).ok()?;
        if !is_env_name(name) {
            return None;
        }
        let value = env_value(name)?;
        return Some((value, 1 + 1 + end + 1));
    }
    let length = rest
        .iter()
        .take_while(|byte| byte.is_ascii_alphanumeric() || **byte == b'_')
        .count();
    if length == 0 {
        return None;
    }
    let name = std::str::from_utf8(rest.get(..length)?).ok()?;
    if !is_env_name(name) {
        return None;
    }
    let value = env_value(name)?;
    Some((value, 1 + length))
}

#[cfg(windows)]
fn expand_windows_percent(bytes: &[u8], index: usize) -> Option<(String, usize)> {
    if bytes.get(index) != Some(&b'%') {
        return None;
    }
    let rest = bytes.get(index + 1..)?;
    let end = rest.iter().position(|byte| *byte == b'%')?;
    if end == 0 {
        return None;
    }
    let name = std::str::from_utf8(rest.get(..end)?).ok()?;
    if !is_env_name(name) {
        return None;
    }
    let value = env_value(name)?;
    Some((value, 1 + end + 1))
}

#[cfg(not(windows))]
fn expand_windows_percent(_bytes: &[u8], _index: usize) -> Option<(String, usize)> {
    None
}

fn is_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {}
        _ => return false,
    }
    chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

fn env_value(name: &str) -> Option<String> {
    std::env::var_os(name).map(|value| value.to_string_lossy().into_owned())
}

fn home_dir() -> Option<PathBuf> {
    let raw = home_dir_raw()?;
    if raw.as_os_str().is_empty() {
        return None;
    }
    Some(resolve_path(&raw))
}

fn home_dir_raw() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        if let Some(profile) = std::env::var_os("USERPROFILE")
            && !profile.is_empty()
        {
            return Some(PathBuf::from(profile));
        }
        let path = std::env::var_os("HOMEPATH")?;
        if path.is_empty() {
            return None;
        }
        let drive = std::env::var_os("HOMEDRIVE").unwrap_or_default();
        let mut text = drive;
        text.push(&path);
        Some(PathBuf::from(text))
    }
    #[cfg(not(windows))]
    {
        if let Some(home) = std::env::var_os("HOME") {
            return Some(PathBuf::from(home));
        }
        dirs::home_dir()
    }
}

fn is_relative_to(path: &Path, root: &Path) -> bool {
    if root.as_os_str().is_empty() {
        return false;
    }
    let mut path_parts = path.components();
    for root_part in root.components() {
        match path_parts.next() {
            Some(path_part) if components_equal(path_part, root_part) => {}
            _ => return false,
        }
    }
    true
}

fn paths_equal(left: &Path, right: &Path) -> bool {
    let mut left_parts = left.components();
    let mut right_parts = right.components();
    loop {
        match (left_parts.next(), right_parts.next()) {
            (None, None) => return true,
            (Some(left_part), Some(right_part)) if components_equal(left_part, right_part) => {}
            _ => return false,
        }
    }
}

fn components_equal(left: Component<'_>, right: Component<'_>) -> bool {
    left == right || case_insensitive_components_equal(left, right)
}

#[cfg(windows)]
fn case_insensitive_components_equal(left: Component<'_>, right: Component<'_>) -> bool {
    match (left, right) {
        (Component::Prefix(left), Component::Prefix(right)) => left
            .as_os_str()
            .to_string_lossy()
            .eq_ignore_ascii_case(&right.as_os_str().to_string_lossy()),
        (Component::Normal(left), Component::Normal(right)) => left
            .to_string_lossy()
            .eq_ignore_ascii_case(&right.to_string_lossy()),
        _ => false,
    }
}

#[cfg(not(windows))]
fn case_insensitive_components_equal(_left: Component<'_>, _right: Component<'_>) -> bool {
    false
}

fn is_filesystem_root(path: &Path) -> bool {
    let mut rooted = false;
    for component in path.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => rooted = true,
            Component::CurDir => {}
            Component::ParentDir | Component::Normal(_) => return false,
        }
    }
    rooted
}

fn anchor_of(path: &Path) -> PathBuf {
    let mut anchor = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => anchor.push(prefix.as_os_str()),
            Component::RootDir => {
                append_root(&mut anchor);
                break;
            }
            _ => break,
        }
    }
    anchor
}

fn append_root(path: &mut PathBuf) {
    if path.as_os_str().is_empty() {
        path.push(std::path::MAIN_SEPARATOR_STR);
        return;
    }
    let mut text = path.as_os_str().to_os_string();
    text.push(std::path::MAIN_SEPARATOR_STR);
    *path = PathBuf::from(text);
}

fn strip_extended(path: PathBuf) -> PathBuf {
    #[cfg(not(windows))]
    {
        path
    }
    #[cfg(windows)]
    {
        let text = path.to_string_lossy();
        if !text.starts_with(r"\\?\") {
            return path;
        }
        PathBuf::from(vyane_core::pathsformats::strip_extended_path_prefix(&text))
    }
}
