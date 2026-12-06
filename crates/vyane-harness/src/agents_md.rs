//! Read bounded `AGENTS.md` project instructions.
//!
//! [`collect_agents_md`] walks from a working directory toward the filesystem
//! root and returns the files it kept, outermost first.
//! [`build_agents_md_context`] renders those files as one text block, or an
//! empty string when none qualify.
//!
//! Discovery only reads file bytes. It does not execute file contents. A
//! missing or unreadable file is skipped. Every named harness adapter places
//! a bounded preamble from this module on the prompt it passes to the CLI.
//! `claude_code`, `codex_cli`, and `cursor_cli` keep that preamble in the
//! single positional after `--`. `kimi_code`, `opencode`, and `codebuddy`
//! keep it in their prompt argument. `grok_build` keeps it in the stdin or
//! prompt-file payload, never in argv. No qualifying instructions leaves
//! that prompt unchanged.
//!
//! Codex CLI also loads `AGENTS.md` from the working directory up to the git
//! root, and Claude Code can import the same file through project settings,
//! so those tools may see the instructions twice. Each resume turn includes
//! the preamble again, so the positional prompt does not depend on earlier
//! turns. On Windows the preamble contains newlines. If the resolved program
//! is a batch file that cannot be unwrapped, launch refuses those arguments
//! before spawn.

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

/// Maximum UTF-8 bytes of the preamble placed on a harness argv.
///
/// [`TOTAL_LIMIT_BYTES`] is far above the Windows command-line limit, so
/// every named harness adapter keeps only this many bytes. When the rendered
/// instructions do not fit, nearer files are kept first and outer files use
/// the budget that remains. Sections are still emitted outermost first. The
/// truncation marker is included in this budget, and every cut stays on a
/// UTF-8 character boundary.
pub const ARGV_PREAMBLE_LIMIT_BYTES: usize = 4096;

/// Replaces the tail of a truncated file when the byte budget can hold it.
const TRUNCATION_MARKER: &[u8] = b"\n\n[AGENTS.md content truncated]\n";

/// Line appended when the argv preamble does not fit in [`ARGV_PREAMBLE_LIMIT_BYTES`].
const ARGV_PREAMBLE_TRUNCATION_MARKER: &str = "\n[AGENTS.md argv preamble truncated]\n";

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
    render_entries(&collect_agents_md(workdir, stop_root))
}

/// Bounded project-instruction preamble for `workdir`, or `None` when no
/// instructions qualify.
///
/// `None` means a harness must leave its argv unchanged. The walk matches
/// [`collect_agents_md`] and stops at the home directory or the filesystem
/// root. Text that fits in [`ARGV_PREAMBLE_LIMIT_BYTES`] is the same block as
/// [`build_agents_md_context`]. A longer block keeps nearer files whole when
/// they fit, shortens farther files to the remaining budget, and appends the
/// truncation marker. The whole preamble stays within the budget.
#[must_use]
pub fn agents_md_argv_preamble(workdir: &Path) -> Option<String> {
    let stop = active_stop_root();
    let entries = collect_agents_md(workdir, stop.as_deref());
    if !entries.iter().any(|(_, text)| !text.trim().is_empty()) {
        return None;
    }
    let rendered = render_entries(&entries);
    if rendered.is_empty() {
        return None;
    }
    Some(bound_collected_preamble(&entries))
}

/// Positional prompt for a harness argv.
///
/// When `workdir` has project instructions, the bounded preamble is prepended
/// to `prompt` as one argument so it can sit behind a single `--`. `None`
/// from [`agents_md_argv_preamble`] leaves `prompt` unchanged.
#[must_use]
pub(crate) fn compose_prompt_with_agents_md(prompt: &str, workdir: Option<&Path>) -> String {
    let Some(dir) = workdir.filter(|dir| !dir.as_os_str().is_empty()) else {
        return prompt.to_string();
    };
    let Some(preamble) = agents_md_argv_preamble(dir) else {
        return prompt.to_string();
    };
    let mut combined = preamble;
    if !combined.ends_with('\n') {
        combined.push('\n');
    }
    combined.push_str(prompt);
    combined
}

fn render_entries(entries: &[(PathBuf, String)]) -> String {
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

fn active_stop_root() -> Option<PathBuf> {
    #[cfg(test)]
    {
        TEST_PREAMBLE_STOP.with(|slot| slot.borrow().clone())
    }
    #[cfg(not(test))]
    {
        None
    }
}

/// Keeps nearer sections when the rendered block exceeds the argv budget.
///
/// `entries` are outermost first, matching [`collect_agents_md`]. Files are
/// accepted from nearest to outermost. A file that does not fit is shortened
/// on a character boundary, and files farther out are omitted. The truncation
/// marker is part of the budget.
fn bound_collected_preamble(entries: &[(PathBuf, String)]) -> String {
    let full = render_entries(entries);
    if full.len() <= ARGV_PREAMBLE_LIMIT_BYTES {
        return full;
    }
    let marker = ARGV_PREAMBLE_TRUNCATION_MARKER;
    let body_limit = ARGV_PREAMBLE_LIMIT_BYTES.saturating_sub(marker.len());
    let mut nearer_first: Vec<(PathBuf, String)> = Vec::new();
    for (path, content) in entries.iter().rev() {
        let trimmed = content.trim_end();
        if render_with_outer(&nearer_first, path, trimmed).len() <= body_limit {
            nearer_first.push((path.clone(), trimmed.to_string()));
            continue;
        }
        let prefix = longest_char_prefix(trimmed, |prefix| {
            render_with_outer(&nearer_first, path, prefix).len() <= body_limit
        });
        if !prefix.is_empty() {
            nearer_first.push((path.clone(), prefix.to_string()));
        }
        break;
    }
    nearer_first.reverse();
    let mut body = render_entries(&nearer_first);
    if body.len() > body_limit {
        let end = floor_char_boundary(&body, body_limit);
        body.truncate(end);
    }
    body.push_str(marker);
    debug_assert!(body.len() <= ARGV_PREAMBLE_LIMIT_BYTES);
    body
}

fn render_with_outer(nearer_first: &[(PathBuf, String)], path: &Path, content: &str) -> String {
    let mut ordered = Vec::with_capacity(nearer_first.len() + 1);
    ordered.push((path.to_path_buf(), content.to_string()));
    for (kept_path, kept_content) in nearer_first.iter().rev() {
        ordered.push((kept_path.clone(), kept_content.clone()));
    }
    render_entries(&ordered)
}

fn longest_char_prefix(text: &str, fits: impl Fn(&str) -> bool) -> &str {
    if text.is_empty() || !fits("") {
        return "";
    }
    if fits(text) {
        return text;
    }
    let mut best = 0usize;
    let mut low = 0usize;
    let mut high = text.len();
    while low < high {
        let mid = low + (high - low) / 2;
        let end = floor_char_boundary(text, mid);
        if end <= low {
            let Some(next) = next_char_end(text, low) else {
                break;
            };
            if next > high || !fits(&text[..next]) {
                break;
            }
            best = next;
            low = next;
            continue;
        }
        if fits(&text[..end]) {
            best = end;
            low = end;
        } else {
            high = end;
        }
    }
    while let Some(next) = next_char_end(text, best) {
        if !fits(&text[..next]) {
            break;
        }
        best = next;
    }
    &text[..best]
}

fn next_char_end(text: &str, index: usize) -> Option<usize> {
    let rest = text.get(index..)?;
    let ch = rest.chars().next()?;
    let next = index + ch.len_utf8();
    (next > index && next <= text.len()).then_some(next)
}

#[cfg(test)]
fn bound_argv_preamble(text: &str) -> String {
    let limit = ARGV_PREAMBLE_LIMIT_BYTES;
    if text.len() <= limit {
        return text.to_string();
    }
    let marker = ARGV_PREAMBLE_TRUNCATION_MARKER;
    let end = floor_char_boundary(text, limit.saturating_sub(marker.len()));
    let mut bounded = String::with_capacity(end + marker.len());
    bounded.push_str(&text[..end]);
    bounded.push_str(marker);
    debug_assert!(bounded.len() <= limit);
    bounded
}

#[cfg(test)]
thread_local! {
    static TEST_PREAMBLE_STOP: std::cell::RefCell<Option<PathBuf>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
struct PreambleStopGuard;

#[cfg(test)]
fn bind_preamble_stop(stop: &Path) -> PreambleStopGuard {
    TEST_PREAMBLE_STOP.with(|slot| *slot.borrow_mut() = Some(stop.to_path_buf()));
    PreambleStopGuard
}

#[cfg(test)]
impl Drop for PreambleStopGuard {
    fn drop(&mut self) {
        TEST_PREAMBLE_STOP.with(|slot| *slot.borrow_mut() = None);
    }
}

fn floor_char_boundary(text: &str, index: usize) -> usize {
    let mut end = index.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    end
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

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod argv_preamble_tests {
    use std::path::{Path, PathBuf};

    use vyane_core::env::EnvPolicy;
    use vyane_core::target::{ModelId, Protocol, Sandbox};
    use vyane_core::task::GenParams;
    use vyane_core::traits::HarnessJob;

    use super::{ARGV_PREAMBLE_TRUNCATION_MARKER, bound_argv_preamble, collect_agents_md};
    use crate::claude_code::{build_argv as claude_argv, build_stream_argv as claude_stream_argv};
    use crate::codebuddy::build_args as codebuddy_args;
    use crate::codex_cli::build_argv as codex_argv;
    use crate::cursor_cli::{build_argv as cursor_argv, build_stream_argv as cursor_stream_argv};
    use crate::grok_build::delivered_prompt as grok_prompt;
    use crate::kimi_code::build_argv as kimi_argv;
    use crate::opencode::build_args as opencode_args;

    fn claude_job(prompt: &str, workdir: Option<PathBuf>) -> HarnessJob {
        HarnessJob {
            prompt: prompt.into(),
            model: ModelId::new(""),
            protocol: Protocol::AnthropicMessages,
            endpoint: None,
            params: GenParams::default(),
            workdir,
            sandbox: Sandbox::ReadOnly,
            resume: None,
            env: EnvPolicy::scrubbed(),
            timeout: None,
            harness_lifecycle_reporter: None,
        }
    }

    fn codex_job(prompt: &str, workdir: Option<PathBuf>) -> HarnessJob {
        let mut job = claude_job(prompt, workdir);
        job.protocol = Protocol::OpenaiResponses;
        job
    }

    fn write_agents(dir: &Path, bytes: &[u8]) {
        std::fs::write(dir.join("AGENTS.md"), bytes).unwrap();
    }

    fn claude_expected(dir: Option<&str>, prompt: &str, stream: bool) -> Vec<String> {
        let mut args = if stream {
            vec![
                "-p".to_string(),
                "--output-format".to_string(),
                "stream-json".to_string(),
                "--verbose".to_string(),
            ]
        } else {
            vec![
                "-p".to_string(),
                "--output-format".to_string(),
                "json".to_string(),
            ]
        };
        args.extend([
            "--permission-mode".to_string(),
            "dontAsk".to_string(),
            "--disallowedTools".to_string(),
            "Bash,Edit,Write,NotebookEdit".to_string(),
        ]);
        if let Some(dir) = dir {
            args.push("--add-dir".to_string());
            args.push(dir.to_string());
        }
        args.push("--".to_string());
        args.push(prompt.to_string());
        args
    }

    fn codex_argv_of(job: &HarnessJob) -> Vec<String> {
        codex_argv(job, "last-message.txt", Protocol::OpenaiResponses).unwrap()
    }

    fn codex_expected(dir: Option<&str>, prompt: &str, resume: Option<&str>) -> Vec<String> {
        let mut args = vec![
            "--ask-for-approval".to_string(),
            "never".to_string(),
            "--sandbox".to_string(),
            "read-only".to_string(),
            "exec".to_string(),
        ];
        if resume.is_some() {
            args.push("resume".to_string());
        }
        args.extend([
            "--json".to_string(),
            "-o".to_string(),
            "last-message.txt".to_string(),
            "--skip-git-repo-check".to_string(),
            "--ignore-user-config".to_string(),
        ]);
        if resume.is_none()
            && let Some(dir) = dir
        {
            args.push("-C".to_string());
            args.push(dir.to_string());
        }
        if let Some(id) = resume {
            args.push(id.to_string());
        }
        args.push("--".to_string());
        args.push(prompt.to_string());
        args
    }

    fn assert_prompt_is_the_only_positional(args: &[String], prompt: &str) {
        let dash = args.iter().position(|arg| arg == "--").unwrap();
        assert_eq!(
            args.iter().filter(|arg| *arg == "--").count(),
            1,
            "{args:?}"
        );
        assert_eq!(dash + 1, args.len() - 1, "{args:?}");
        let positional = args.last().unwrap();
        assert!(positional.ends_with(prompt), "{positional}");
        assert_eq!(&args[dash + 1], positional);
        if prompt == "--help" {
            assert!(
                !args.iter().any(|arg| arg == "--help"),
                "prompt must not be its own flag: {args:?}"
            );
        }
        if prompt == "-p" {
            let flags = args.iter().filter(|arg| *arg == "-p").count();
            if args.iter().any(|arg| arg == "--permission-mode") {
                assert_eq!(flags, 1, "{args:?}");
            } else {
                assert_eq!(flags, 0, "{args:?}");
            }
        }
    }

    #[test]
    fn absent_or_empty_agents_md_keeps_argv_identical() {
        for prompt in ["hello", "--help", "-p"] {
            let bare = claude_job(prompt, None);
            assert_eq!(claude_argv(&bare), claude_expected(None, prompt, false));
            assert_eq!(
                claude_stream_argv(&bare),
                claude_expected(None, prompt, true)
            );
            assert_eq!(
                codex_argv_of(&codex_job(prompt, None)),
                codex_expected(None, prompt, None)
            );

            let empty_workdir = claude_job(prompt, Some(PathBuf::new()));
            let empty_args = claude_argv(&empty_workdir);
            assert_eq!(empty_args.last().map(String::as_str), Some(prompt));
            assert!(
                empty_args
                    .windows(2)
                    .any(|window| window == ["--add-dir", ""])
            );
        }

        let root = tempfile::tempdir().unwrap();
        let _stop = super::bind_preamble_stop(root.path());
        let dir = root.path().display().to_string();
        for prompt in ["hello", "--help", "-p"] {
            let job = claude_job(prompt, Some(root.path().to_path_buf()));
            assert_eq!(
                claude_argv(&job),
                claude_expected(Some(&dir), prompt, false)
            );
            assert_eq!(
                claude_stream_argv(&job),
                claude_expected(Some(&dir), prompt, true)
            );
            assert_eq!(
                codex_argv_of(&codex_job(prompt, Some(root.path().to_path_buf()))),
                codex_expected(Some(&dir), prompt, None)
            );
        }

        for bytes in [b"".as_slice(), b" \n\t\n".as_slice()] {
            write_agents(root.path(), bytes);
            let entries = collect_agents_md(root.path(), Some(root.path()));
            assert_eq!(entries.len(), 1);
            assert!(entries.iter().all(|(_, text)| text.trim().is_empty()));
            assert!(super::agents_md_argv_preamble(root.path()).is_none());
            for prompt in ["--help", "-p"] {
                let job = claude_job(prompt, Some(root.path().to_path_buf()));
                assert_eq!(
                    claude_argv(&job),
                    claude_expected(Some(&dir), prompt, false)
                );
                assert_eq!(
                    claude_stream_argv(&job),
                    claude_expected(Some(&dir), prompt, true)
                );
                assert_eq!(
                    codex_argv_of(&codex_job(prompt, Some(root.path().to_path_buf()))),
                    codex_expected(Some(&dir), prompt, None)
                );
            }
        }
    }

    #[test]
    fn small_agents_md_is_prepended_after_end_of_options() {
        let root = tempfile::tempdir().unwrap();
        let _stop = super::bind_preamble_stop(root.path());
        write_agents(root.path(), "Prefer small patches.\n规则\n".as_bytes());
        assert_eq!(collect_agents_md(root.path(), Some(root.path())).len(), 1);
        let rendered = super::build_agents_md_context(root.path(), Some(root.path()));
        assert!(rendered.len() <= 4096, "{}", rendered.len());
        assert!(rendered.contains("Prefer small patches."));
        assert!(rendered.contains('规'));
        assert_eq!(rendered.matches("--- BEGIN AGENTS.md:").count(), 1);
        assert!(!rendered.contains("[AGENTS.md argv preamble truncated]"));
        let preamble = super::agents_md_argv_preamble(root.path()).unwrap();
        assert_eq!(preamble, rendered);

        let dir = root.path().display().to_string();
        for prompt in ["--help", "-p"] {
            let positional = format!("{preamble}{prompt}");
            let claude = claude_job(prompt, Some(root.path().to_path_buf()));
            let one_shot = claude_argv(&claude);
            let stream = claude_stream_argv(&claude);
            assert_eq!(one_shot, claude_expected(Some(&dir), &positional, false));
            assert_eq!(stream, claude_expected(Some(&dir), &positional, true));
            assert_prompt_is_the_only_positional(&one_shot, prompt);
            assert_prompt_is_the_only_positional(&stream, prompt);

            let codex = codex_job(prompt, Some(root.path().to_path_buf()));
            let fresh = codex_argv_of(&codex);
            assert_eq!(fresh, codex_expected(Some(&dir), &positional, None));
            assert_prompt_is_the_only_positional(&fresh, prompt);

            let mut resumed = codex;
            resumed.resume = Some("thread-9".into());
            let resume_args = codex_argv_of(&resumed);
            assert_eq!(
                resume_args,
                codex_expected(None, &positional, Some("thread-9"))
            );
            assert!(!resume_args.iter().any(|arg| arg == "-C"));
            assert_prompt_is_the_only_positional(&resume_args, prompt);
        }
    }

    #[test]
    fn oversized_agents_md_preamble_stays_within_4096_bytes() {
        let root = tempfile::tempdir().unwrap();
        let _stop = super::bind_preamble_stop(root.path());
        let tail = "UNIQUE_ARGV_TAIL_MUST_BE_ABSENT";
        let mut body = String::from("规则😀");
        body.push_str(&"A".repeat(8_000));
        body.push_str(tail);
        assert!(body.len() > 4096);
        assert!(body.len() < 256 * 1024);
        write_agents(root.path(), body.as_bytes());
        assert_eq!(collect_agents_md(root.path(), Some(root.path())).len(), 1);

        for prompt in ["--help", "-p"] {
            let workdir = Some(root.path().to_path_buf());
            let check = |args: Vec<String>| {
                assert_prompt_is_the_only_positional(&args, prompt);
                let positional = args.last().unwrap();
                let preamble = positional.strip_suffix(prompt).unwrap();
                assert!(
                    preamble.len() <= 4096,
                    "preamble is {} bytes",
                    preamble.len()
                );
                assert!(preamble.contains("[AGENTS.md argv preamble truncated]"));
                assert!(preamble.contains('规'));
                assert!(preamble.contains('😀'));
                assert!(!preamble.contains('\u{FFFD}'));
                assert!(!preamble.contains(tail), "{preamble}");
                assert!(preamble.ends_with(ARGV_PREAMBLE_TRUNCATION_MARKER));
            };
            check(claude_argv(&claude_job(prompt, workdir.clone())));
            check(claude_stream_argv(&claude_job(prompt, workdir.clone())));
            check(codex_argv_of(&codex_job(prompt, workdir)));
        }
    }

    #[test]
    fn bound_argv_preamble_keeps_a_utf8_boundary_inside_4096() {
        let emoji = "😀";
        assert_eq!(emoji.len(), 4);
        let keep = 4096 - ARGV_PREAMBLE_TRUNCATION_MARKER.len();
        let mut raw = vec![b'x'; 5_000];
        let start = keep - 1;
        raw[start..start + emoji.len()].copy_from_slice(emoji.as_bytes());
        let tail_at = raw.len() - 4;
        raw[tail_at..].copy_from_slice(b"TAIL");
        let text = String::from_utf8(raw).unwrap();
        assert!(text.len() > 4096);

        let bounded = bound_argv_preamble(&text);
        assert!(bounded.len() <= 4096, "{}", bounded.len());
        assert!(bounded.ends_with(ARGV_PREAMBLE_TRUNCATION_MARKER));
        assert!(!bounded.contains(emoji));
        assert!(!bounded.contains('\u{FFFD}'));
        assert!(!bounded.contains("TAIL"));
        assert_eq!(
            bounded.len(),
            (keep - 1) + ARGV_PREAMBLE_TRUNCATION_MARKER.len()
        );
    }

    #[test]
    fn nested_agents_md_keeps_the_nearer_file_within_4096_bytes() {
        let root = tempfile::tempdir().unwrap();
        let child = root.path().join("child");
        std::fs::create_dir(&child).unwrap();
        let _stop = super::bind_preamble_stop(root.path());

        let mut outer = String::from("OUTER_START ");
        outer.push_str(&"O".repeat(5_500));
        outer.push_str("OUTER_TAIL_MUST_DROP");
        write_agents(root.path(), outer.as_bytes());
        write_agents(&child, b"INNER_OVERRIDE_RULE\n");

        let entries = collect_agents_md(&child, Some(root.path()));
        assert_eq!(entries.len(), 2, "{entries:?}");
        let inner_path = &entries[1].0;
        assert!(entries[1].1.contains("INNER_OVERRIDE_RULE"));

        let preamble = super::agents_md_argv_preamble(&child).unwrap();
        assert!(
            preamble.len() <= 4096,
            "preamble is {} bytes",
            preamble.len()
        );
        let begin = format!("--- BEGIN AGENTS.md: {} ---", inner_path.display());
        let end = format!("--- END AGENTS.md: {} ---", inner_path.display());
        let begin_at = preamble.find(&begin).expect(&preamble);
        let rule_at = preamble.find("INNER_OVERRIDE_RULE").expect(&preamble);
        let end_at = preamble.find(&end).expect(&preamble);
        assert!(begin_at < rule_at && rule_at < end_at, "{preamble}");
        assert!(preamble.contains("OUTER_START"));
        assert!(!preamble.contains("OUTER_TAIL_MUST_DROP"), "{preamble}");
        assert!(preamble.ends_with(ARGV_PREAMBLE_TRUNCATION_MARKER));
        assert!(!preamble.contains('\u{FFFD}'));

        let prompt = "--help";
        let args = claude_argv(&claude_job(prompt, Some(child)));
        assert_prompt_is_the_only_positional(&args, prompt);
        let carried = args.last().unwrap().strip_suffix(prompt).unwrap();
        assert!(carried.len() <= 4096, "preamble is {} bytes", carried.len());
        assert!(carried.contains("INNER_OVERRIDE_RULE"));
    }

    fn named_prompts(job: &HarnessJob) -> Vec<String> {
        vec![
            cursor_argv(job).unwrap().last().unwrap().clone(),
            cursor_stream_argv(job).unwrap().last().unwrap().clone(),
            kimi_argv(job).unwrap()[1].clone(),
            opencode_args(job).unwrap()[1].clone(),
            codebuddy_args(job).unwrap()[1].clone(),
            grok_prompt(job),
        ]
    }

    #[test]
    fn remaining_named_adapters_prepend_a_bounded_preamble_or_stay_silent() {
        let root = tempfile::tempdir().unwrap();
        let _stop = super::bind_preamble_stop(root.path());
        let prompt = "--help";
        let missing = claude_job(prompt, Some(root.path().to_path_buf()));
        let bare = claude_job(prompt, None);
        let empty_dir = claude_job(prompt, Some(PathBuf::new()));

        for job in [&missing, &bare, &empty_dir] {
            for positional in named_prompts(job) {
                assert_eq!(positional, prompt, "{positional}");
            }
        }
        write_agents(root.path(), b" \n\t\n");
        for positional in named_prompts(&missing) {
            assert_eq!(positional, prompt, "{positional}");
        }

        write_agents(root.path(), b"Prefer small patches.\n");
        let preamble = super::agents_md_argv_preamble(root.path()).unwrap();
        assert!(preamble.len() <= 4096, "{}", preamble.len());
        assert!(!preamble.contains("[AGENTS.md argv preamble truncated]"));
        let expected = format!("{preamble}{prompt}");
        let cursor = cursor_argv(&missing).unwrap();
        assert_eq!(cursor[cursor.len() - 2], "--");
        assert_eq!(cursor.last().unwrap(), &expected);
        assert_eq!(
            cursor_stream_argv(&missing).unwrap().last().unwrap(),
            &expected
        );
        let kimi = kimi_argv(&missing).unwrap();
        assert_eq!(kimi[0], "-p");
        assert_eq!(kimi[1], expected);
        let opencode = opencode_args(&missing).unwrap();
        assert_eq!(opencode[0], "run");
        assert_eq!(opencode[1], expected);
        let codebuddy = codebuddy_args(&missing).unwrap();
        assert_eq!(codebuddy[0], "-p");
        assert_eq!(codebuddy[1], expected);
        assert_eq!(grok_prompt(&missing), expected);
        for args in [&kimi, &opencode, &codebuddy] {
            assert_eq!(
                args.iter()
                    .filter(|arg| arg.contains("Prefer small patches."))
                    .count(),
                1,
                "{args:?}"
            );
        }

        let tail = "UNIQUE_ARGV_TAIL_MUST_BE_ABSENT";
        let mut body = String::from("规则😀");
        body.push_str(&"A".repeat(8_000));
        body.push_str(tail);
        write_agents(root.path(), body.as_bytes());
        for positional in named_prompts(&missing) {
            let carried = positional.strip_suffix(prompt).unwrap();
            assert!(carried.len() <= 4096, "preamble is {} bytes", carried.len());
            assert!(carried.contains("[AGENTS.md argv preamble truncated]"));
            assert!(carried.contains('规'));
            assert!(carried.contains('😀'));
            assert!(!carried.contains('\u{FFFD}'));
            assert!(!carried.contains(tail), "{carried}");
            assert!(carried.ends_with(ARGV_PREAMBLE_TRUNCATION_MARKER));
        }
    }
}
