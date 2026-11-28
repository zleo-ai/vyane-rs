//! Executable lookup and safe batch-file launch helpers for POSIX and Windows.
//!
//! On POSIX each public helper is a straightforward native check:
//!
//! * [`is_executable_file`] checks that a path resolves to an existing regular
//!   file with an execute bit (`mode & 0o111 != 0`).
//! * [`resolve_executable_path`] returns the path unchanged when it is
//!   executable.
//! * [`which`] searches explicit paths directly and bare command names across
//!   `PATH`.
//! * [`launch_argv`] returns the argument vector untouched.
//!
//! Windows has no execute bit and no shebangs, and `CreateProcess` runs
//! `.bat`/`.cmd` wrappers through `cmd.exe`, which re-parses command lines
//! according to batch syntax (`&`, `|`, `%`, `^`, ... — the BatBadBut class of
//! command-injection vulnerabilities):
//!
//! * **Executable extensions.** Only `.com`, `.exe`, `.bat`, and `.cmd`
//!   (ordered and filtered by `PATHEXT`) count as launchable. Extensionless
//!   files and script-host extensions (`.js`, `.vbs`, `.ps1`) are never
//!   launchable.
//! * **Lookup.** [`which`] never returns an implicit current-directory hit on
//!   Windows; bare commands only match files under absolute `PATH` directories
//!   with launchable extensions, and appended suffixes are normalized to
//!   lowercase. Explicit paths with a separator resolve through
//!   [`resolve_executable_path`].
//! * **Forwarding batch shims.** [`cmd_shim_target`] unwraps pure forwarding
//!   shims (`"<program>" <fixed args> %*`, including npm/pnpm `dp0`/`%~dp0`/
//!   `%_prog%` and `IF EXIST ... ELSE` templates) up to 3 hops, refusing
//!   unknown variables, redirections, pipes, non-harmless `SET` assignments,
//!   cycles, or any target that is not a direct non-interpreter `.exe`/`.com`
//!   (checked by basename, canonicalized realpath, and on Windows a safe
//!   size + SHA-256 disguised-interpreter check against system and `PATH`
//!   interpreters).
//! * **Safe launch.** [`launch_argv`] unwraps forwarding shims directly to the
//!   target executable. Multi-hop chains (`hops > 1`) additionally require
//!   every caller argument to consist of literal batch-safe characters with no
//!   fallback to `cmd.exe`. Unwrappable batch files require both a batch-safe
//!   program path and batch-safe arguments, failing closed with
//!   [`UnsafeBatchLaunchError`] otherwise.
//!
//! This module stands alone and is not yet wired into the harness probe, the
//! harness spawn path, or the CLI.

use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use sha2::{Digest, Sha256};

/// `true` when this build targets Windows.
pub const IS_WINDOWS: bool = cfg!(windows);

/// Extensions `CreateProcess` can launch, in the default order used when
/// `PATHEXT` is unset or contains no launchable entries.
const LAUNCHABLE_DEFAULT: &[&str] = &[".com", ".exe", ".bat", ".cmd"];

/// Batch-script extensions that `CreateProcess` dispatches through `cmd.exe`.
const BATCH_EXTENSIONS: &[&str] = &[".bat", ".cmd"];

/// Direct executable extensions that `CreateProcess` launches without a shell.
const DIRECT_EXECUTABLE_EXTENSIONS: &[&str] = &[".exe", ".com"];

/// Maximum shim size we will read and parse (64 KiB).
const SHIM_MAX_BYTES: usize = 64 * 1024;

/// Maximum number of batch-shim hops followed when unwrapping a chain.
const SHIM_MAX_DEPTH: usize = 3;

/// Variables a forwarding shim may `SET` without changing target semantics.
const SHIM_HARMLESS_SET: &[&str] = &["dp0", "_prog", "pathext"];

/// Programs that interpret, re-parse, or re-dispatch their command line and
/// must never be the final target of an unwrapped shim.
const INTERPRETER_PROGRAMS: &[&str] = &[
    "cmd",
    "command",
    "powershell",
    "powershell_ise",
    "pwsh",
    "wscript",
    "cscript",
    "mshta",
    "rundll32",
    "start",
    "forfiles",
    "msiexec",
    "regsvr32",
    "conhost",
    "explorer",
    "wt",
    "bash",
    "sh",
    "wsl",
];

/// `cmd.exe` internal commands: a bare command line such as `echo %*` invokes
/// the builtin rather than a same-named executable on `PATH`.
const CMD_BUILTINS: &[&str] = &[
    "assoc", "break", "call", "cd", "chdir", "cls", "color", "copy", "date", "del", "dir", "dpath",
    "echo", "endlocal", "erase", "exit", "for", "ftype", "goto", "if", "keys", "md", "mkdir",
    "mklink", "move", "path", "pause", "popd", "prompt", "pushd", "rd", "rem", "ren", "rename",
    "rmdir", "set", "setlocal", "shift", "start", "time", "title", "type", "ver", "verify", "vol",
];

/// Default POSIX search path used when `PATH` is unset.
const POSIX_DEFAULT_PATH: &str = "/bin:/usr/bin";

/// Error returned when a `.bat`/`.cmd` program cannot be started safely with
/// the supplied arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsafeBatchLaunchError {
    message: String,
}

impl UnsafeBatchLaunchError {
    /// Construct a new error carrying a diagnostic message.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// The human-readable reason the batch launch was refused.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for UnsafeBatchLaunchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for UnsafeBatchLaunchError {}

impl From<UnsafeBatchLaunchError> for io::Error {
    fn from(err: UnsafeBatchLaunchError) -> Self {
        io::Error::other(err)
    }
}

impl From<io::Error> for UnsafeBatchLaunchError {
    fn from(err: io::Error) -> Self {
        Self::new(err.to_string())
    }
}

/// Whether `name` contains a path separator and therefore names a path rather
/// than a bare command name.
///
/// On POSIX this checks for `/`. On Windows this checks for `\` or `/`.
#[must_use]
pub fn has_path_separator(name: &str) -> bool {
    has_path_separator_on(name, IS_WINDOWS)
}

/// Whether `path` is an existing regular file this platform can execute.
///
/// On POSIX this checks that `path` is an existing file with an execute bit
/// (`mode & 0o111 != 0`). On Windows this checks that `path` is an existing
/// file whose extension is a launchable `PATHEXT` extension (`.com`, `.exe`,
/// `.bat`, or `.cmd`).
#[must_use]
pub fn is_executable_file(path: &Path) -> bool {
    let pathext = env_pathext();
    let env = LookupEnv::host(None, pathext.as_deref());
    is_executable_file_with(path, &env)
}

/// Resolve an explicit program path, or `None` when it is not executable.
///
/// On POSIX this returns `Some(path.to_path_buf())` when `path` is executable.
/// On Windows this returns `path` when it already carries a launchable
/// extension and exists, otherwise the first existing `path + ext` across the
/// launchable `PATHEXT` extensions in order.
#[must_use]
pub fn resolve_executable_path(path: &Path) -> Option<PathBuf> {
    let pathext = env_pathext();
    let env = LookupEnv::host(None, pathext.as_deref());
    resolve_executable_path_with(path, &env)
}

/// Locate `cmd` on `path` (or the process `PATH` when `path` is `None`).
///
/// On POSIX this checks explicit paths directly and searches `PATH` for an
/// existing executable file. On Windows bare names are only searched under
/// absolute `PATH` directories with launchable extensions (`.com`, `.exe`,
/// `.bat`, `.cmd` in `PATHEXT` order) so an implicit current-directory hit or
/// a script-host file (`.js`, `.vbs`, `.ps1`) is never returned; appended
/// suffixes are normalized to lowercase.
#[must_use]
pub fn which(cmd: &str, path: Option<&OsStr>) -> Option<PathBuf> {
    let pathext = env_pathext();
    let env_path = if path.is_none() {
        std::env::var_os("PATH")
    } else {
        None
    };
    let effective_path = path.or(env_path.as_deref());
    let env = LookupEnv::host(effective_path, pathext.as_deref());
    which_with(cmd, &env)
}

/// Return `[program, fixed_args...]` for a forwarding `.bat`/`.cmd` shim, or
/// `None` if `path` is not a pure forwarding shim to a direct non-interpreter
/// `.exe`/`.com`.
///
/// Shims may chain through up to 3 batch files. Unknown variables,
/// redirections, pipes, non-harmless `SET` statements, multiple commands
/// without `IF ... ELSE`, cycles, scripts, and interpreters (including
/// canonicalized aliases and, on Windows, byte-copied disguised interpreters)
/// all return `None`.
#[must_use]
pub fn cmd_shim_target(path: &Path) -> Option<Vec<String>> {
    let pathext = env_pathext();
    let env_path = std::env::var_os("PATH");
    let env = LookupEnv::host(env_path.as_deref(), pathext.as_deref());
    cmd_shim_target_with(path, &env, None)
}

/// Prepare `argv` for subprocess execution without exposing batch files to
/// `cmd.exe` command injection.
///
/// On POSIX this returns `Ok(argv.to_vec())` unchanged. On Windows:
///
/// 1. `argv[0]` is resolved via [`which`] (bare names) or
///    [`resolve_executable_path`] (paths with separators).
/// 2. Non-batch targets are returned directly.
/// 3. Forwarding `.bat`/`.cmd` shims are unwrapped to their direct `.exe`/`.com`
///    target plus fixed arguments. Multi-hop chains (`hops > 1`) require every
///    caller argument to be batch-safe, failing closed with
///    [`UnsafeBatchLaunchError`] with no fallback to `cmd.exe`.
/// 4. Unwrappable batch files require both a batch-safe program path and
///    batch-safe arguments, otherwise returning [`UnsafeBatchLaunchError`].
pub fn launch_argv(argv: &[String]) -> Result<Vec<String>, UnsafeBatchLaunchError> {
    if !IS_WINDOWS || argv.is_empty() {
        return Ok(argv.to_vec());
    }
    let pathext = env_pathext();
    let env_path = std::env::var_os("PATH");
    let env = LookupEnv::host(env_path.as_deref(), pathext.as_deref());
    launch_argv_with(argv, &env, None)
}

// ── Cross-platform testable core ─────────────────────────────────────────────

/// Explicit platform and lookup environment used by internal helpers and tests
/// so both POSIX and Windows rules are exercised on every CI platform.
#[derive(Debug, Clone)]
pub(crate) struct LookupEnv<'a> {
    pub(crate) on_windows: bool,
    pub(crate) path: Option<&'a OsStr>,
    pub(crate) pathext: Option<&'a str>,
    pub(crate) check_disguised_interpreters: bool,
}

impl<'a> LookupEnv<'a> {
    fn host(path: Option<&'a OsStr>, pathext: Option<&'a str>) -> Self {
        Self {
            on_windows: IS_WINDOWS,
            path,
            pathext,
            check_disguised_interpreters: IS_WINDOWS,
        }
    }
}

pub(crate) fn has_path_separator_on(name: &str, on_windows: bool) -> bool {
    if on_windows {
        name.contains('\\') || name.contains('/')
    } else {
        name.contains('/')
    }
}

fn env_pathext() -> Option<String> {
    std::env::var("PATHEXT").ok()
}

pub(crate) fn launchable_extensions_from(pathext: Option<&str>) -> Vec<&'static str> {
    let mut ordered = Vec::new();
    if let Some(raw) = pathext {
        for item in raw.split(';') {
            let ext = item.trim().to_ascii_lowercase();
            if let Some(&canonical) = LAUNCHABLE_DEFAULT.iter().find(|&&d| d == ext)
                && !ordered.contains(&canonical)
            {
                ordered.push(canonical);
            }
        }
    }
    if ordered.is_empty() {
        LAUNCHABLE_DEFAULT.to_vec()
    } else {
        ordered
    }
}

/// Split a path string into `(stem, ext)` for the basename component, matching
/// Python's `os.path.splitext(os.path.basename(path))` semantics: leading dots
/// on a basename (`.exe`, `..cmd`) are not treated as an extension.
fn basename_stem_and_ext_lower(path: &str, on_windows: bool) -> (String, Option<String>) {
    let basename = if on_windows {
        path.rsplit(['\\', '/']).next().unwrap_or(path)
    } else {
        path.rsplit('/').next().unwrap_or(path)
    };
    let non_dot_idx = basename.find(|c| c != '.');
    let Some(start) = non_dot_idx else {
        return (basename.to_ascii_lowercase(), None);
    };
    let tail = &basename[start..];
    match tail.rfind('.') {
        Some(rel_dot) => {
            let dot_idx = start + rel_dot;
            let stem = basename[..dot_idx].to_ascii_lowercase();
            let ext = basename[dot_idx..].to_ascii_lowercase();
            (stem, Some(ext))
        }
        None => (basename.to_ascii_lowercase(), None),
    }
}

fn path_ext_lower(path: &str, on_windows: bool) -> Option<String> {
    basename_stem_and_ext_lower(path, on_windows).1
}

fn is_batch_file(path: &str, on_windows: bool) -> bool {
    path_ext_lower(path, on_windows)
        .as_deref()
        .is_some_and(|ext| BATCH_EXTENSIONS.contains(&ext))
}

fn windows_candidates(path: &str, pathext: Option<&str>) -> Vec<String> {
    let exts = launchable_extensions_from(pathext);
    if path_ext_lower(path, true)
        .as_deref()
        .is_some_and(|ext| exts.contains(&ext))
    {
        return vec![path.to_owned()];
    }
    exts.into_iter().map(|ext| format!("{path}{ext}")).collect()
}

pub(crate) fn is_executable_file_with(path: &Path, env: &LookupEnv<'_>) -> bool {
    if path.as_os_str().is_empty() {
        return false;
    }
    if !env.on_windows {
        return is_posix_executable_file(path);
    }
    let path_str = path.to_string_lossy();
    let exts = launchable_extensions_from(env.pathext);
    let has_launchable_ext = path_ext_lower(&path_str, true)
        .as_deref()
        .is_some_and(|ext| exts.contains(&ext));
    has_launchable_ext && path.is_file()
}

#[cfg(unix)]
fn is_posix_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    match std::fs::metadata(path) {
        Ok(meta) => meta.is_file() && (meta.permissions().mode() & 0o111 != 0),
        Err(_) => false,
    }
}

#[cfg(not(unix))]
fn is_posix_executable_file(path: &Path) -> bool {
    std::fs::metadata(path)
        .map(|meta| meta.is_file())
        .unwrap_or(false)
}

pub(crate) fn resolve_executable_path_with(path: &Path, env: &LookupEnv<'_>) -> Option<PathBuf> {
    if path.as_os_str().is_empty() {
        return None;
    }
    if !env.on_windows {
        return is_executable_file_with(path, env).then(|| path.to_path_buf());
    }
    let path_str = path.to_string_lossy();
    for candidate in windows_candidates(&path_str, env.pathext) {
        let candidate_path = PathBuf::from(&candidate);
        if candidate_path.is_file() {
            return Some(candidate_path);
        }
    }
    None
}

/// Whether `dir` is an absolute Windows directory path (drive-anchored such as
/// `C:\foo` or `C:/foo`, UNC `\\host\share`, or root-anchored `\foo` / `/foo`).
/// Relative entries like `.`, `bin`, or drive-relative `C:foo` return `false`.
fn is_windows_abs_dir(dir: &str) -> bool {
    let bytes = dir.as_bytes();
    let rest = if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        &dir[2..]
    } else {
        dir
    };
    rest.starts_with('\\') || rest.starts_with('/')
}

pub(crate) fn which_with(cmd: &str, env: &LookupEnv<'_>) -> Option<PathBuf> {
    if cmd.is_empty() {
        return None;
    }
    if has_path_separator_on(cmd, env.on_windows) {
        return resolve_executable_path_with(Path::new(cmd), env);
    }
    if !env.on_windows {
        let default_os = OsString::from(POSIX_DEFAULT_PATH);
        let search = env.path.unwrap_or(default_os.as_os_str());
        for dir in split_posix_path(search) {
            let candidate = if dir.as_os_str().is_empty() {
                PathBuf::from(cmd)
            } else {
                dir.join(cmd)
            };
            if is_executable_file_with(&candidate, env) {
                return Some(candidate);
            }
        }
        return None;
    }

    let search = env.path?;
    let search_str = search.to_string_lossy();
    let candidates = windows_candidates(cmd, env.pathext);
    for raw_dir in search_str.split(';') {
        let dir = raw_dir.trim().trim_matches('"');
        if dir.is_empty() || !is_windows_abs_dir(dir) {
            continue;
        }
        let dir_path = Path::new(dir);
        for name in &candidates {
            let candidate = dir_path.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

fn split_posix_path(path: &OsStr) -> Vec<PathBuf> {
    #[cfg(unix)]
    {
        std::env::split_paths(path).collect()
    }
    #[cfg(not(unix))]
    {
        path.to_string_lossy()
            .split(':')
            .map(PathBuf::from)
            .collect()
    }
}

// ── Character safety rules (BatBadBut) ───────────────────────────────────────

/// Characters `cmd.exe` passes through literally in a batch command line:
/// Unicode alphanumeric, `_`, `-`, `+`, `.`, `/`, `\`, `:`, `@`, `#`, `~`,
/// `[`, `]`, `{`, `}`, `'`, space, and tab.
fn is_batch_safe_arg_char(ch: char) -> bool {
    ch.is_alphanumeric()
        || matches!(
            ch,
            '_' | '-'
                | '+'
                | '.'
                | '/'
                | '\\'
                | ':'
                | '@'
                | '#'
                | '~'
                | '['
                | ']'
                | '{'
                | '}'
                | '\''
                | ' '
                | '\t'
        )
}

pub(crate) fn is_batch_safe_argument(arg: &str) -> bool {
    arg.chars().all(is_batch_safe_arg_char)
}

/// Program paths may additionally contain `(` and `)` (for example
/// `Program Files (x86)`).
pub(crate) fn is_batch_safe_program(program: &str) -> bool {
    program
        .chars()
        .all(|ch| is_batch_safe_arg_char(ch) || ch == '(' || ch == ')')
}

// ── Batch shim parsing ───────────────────────────────────────────────────────

fn read_shim(path: &Path) -> Option<Vec<String>> {
    let file = File::open(path).ok()?;
    let mut data = Vec::new();
    file.take((SHIM_MAX_BYTES + 1) as u64)
        .read_to_end(&mut data)
        .ok()?;
    if data.len() > SHIM_MAX_BYTES || data.contains(&0) {
        return None;
    }
    let text = String::from_utf8(data).ok()?;
    Some(split_shim_lines(&text))
}

/// Split lines on `\r\n`, `\n`, or lone `\r` and trim each line, matching
/// Python's `[line.strip() for line in text.splitlines()]`.
fn split_shim_lines(text: &str) -> Vec<String> {
    let mut lines = Vec::new();
    let bytes = text.as_bytes();
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\r' {
            lines.push(text[start..i].trim().to_owned());
            if i + 1 < bytes.len() && bytes[i + 1] == b'\n' {
                i += 2;
            } else {
                i += 1;
            }
            start = i;
        } else if bytes[i] == b'\n' {
            lines.push(text[start..i].trim().to_owned());
            i += 1;
            start = i;
        } else {
            i += 1;
        }
    }
    if start < bytes.len() {
        lines.push(text[start..].trim().to_owned());
    }
    lines
}

/// Strip an ASCII case-insensitive prefix without slicing inside a multi-byte
/// UTF-8 character.
fn strip_ascii_prefix_ignore_case<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if !prefix.is_ascii() {
        return None;
    }
    let head = s.as_bytes().get(..prefix.len())?;
    if !head.eq_ignore_ascii_case(prefix.as_bytes()) {
        return None;
    }
    // `head` matched pure ASCII bytes, so `prefix.len()` is guaranteed to be a
    // UTF-8 character boundary.
    Some(&s[prefix.len()..])
}

/// Strip a case-insensitive ASCII keyword followed by at least one whitespace
/// character.
fn strip_keyword_ws<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let rest = strip_ascii_prefix_ignore_case(s, kw)?;
    let first = rest.chars().next()?;
    if !first.is_whitespace() {
        return None;
    }
    Some(rest.trim_start())
}

fn is_shim_else_line(line: &str) -> bool {
    let Some(rest) = line.strip_prefix(')') else {
        return false;
    };
    let Some(after) = strip_ascii_prefix_ignore_case(rest.trim_start(), "else") else {
        return false;
    };
    match after.chars().next() {
        None => true,
        Some(ch) => !(ch.is_alphanumeric() || ch == '_'),
    }
}

/// Match statements that only steer control flow inside a forwarding shim.
fn is_shim_noise(line: &str) -> bool {
    // Exact keywords and simple prefixes.
    if line.eq_ignore_ascii_case("setlocal")
        || line.eq_ignore_ascii_case("endlocal")
        || line == ")"
        || line.starts_with("::")
    {
        return true;
    }

    // `rem` or `rem <anything>`
    if line.eq_ignore_ascii_case("rem") || strip_keyword_ws(line, "rem").is_some() {
        return true;
    }

    // `:<label>` (single non-whitespace token)
    if let Some(label) = line.strip_prefix(':')
        && !label.is_empty()
        && !label.chars().any(char::is_whitespace)
    {
        return true;
    }

    // `echo off`
    if let Some(rest) = strip_keyword_ws(line, "echo")
        && rest.eq_ignore_ascii_case("off")
    {
        return true;
    }

    // `goto <label>`
    if let Some(rest) = strip_keyword_ws(line, "goto")
        && !rest.is_empty()
        && !rest.chars().any(char::is_whitespace)
    {
        return true;
    }

    // `exit /b` or `exit /b <digits>`
    if let Some(rest) = strip_keyword_ws(line, "exit") {
        if rest.eq_ignore_ascii_case("/b") {
            return true;
        }
        if let Some(code) = strip_keyword_ws(rest, "/b")
            && !code.is_empty()
            && code.chars().all(|c| c.is_ascii_digit())
        {
            return true;
        }
    }

    // `call :<label>`
    if let Some(rest) = strip_keyword_ws(line, "call")
        && let Some(label) = rest.strip_prefix(':')
        && !label.is_empty()
        && !label.chars().any(char::is_whitespace)
    {
        return true;
    }

    // `) else (`
    if let Some(rest) = line.strip_prefix(')')
        && let Some(after) = strip_ascii_prefix_ignore_case(rest.trim_start(), "else")
        && after.trim_start() == "("
    {
        return true;
    }

    // `if [not] exist "<path>" (`
    if let Some(after_if) = strip_keyword_ws(line, "if") {
        let after_opt_not = strip_keyword_ws(after_if, "not").unwrap_or(after_if);
        if let Some(after_exist) = strip_keyword_ws(after_opt_not, "exist")
            && let Some(before_paren) = after_exist.strip_suffix('(')
        {
            let quoted = before_paren.trim_end();
            if let Some(inner) = quoted.strip_prefix('"').and_then(|s| s.strip_suffix('"'))
                && !inner.contains('"')
            {
                return true;
            }
        }

        // `if not defined <var> (`
        if let Some(after_not) = strip_keyword_ws(after_if, "not")
            && let Some(after_defined) = strip_keyword_ws(after_not, "defined")
            && let Some(before_paren) = after_defined.strip_suffix('(')
        {
            let var = before_paren.trim_end();
            if !var.is_empty() && !var.chars().any(char::is_whitespace) {
                return true;
            }
        }
    }

    false
}

/// Parse `set [/<flag>] ["]<name>=<value>["]`.
fn parse_set_line(line: &str) -> Option<(String, String)> {
    let mut rest = strip_keyword_ws(line, "set")?;
    // Optional `/<ascii-letter>` switch followed by whitespace.
    let bytes = rest.as_bytes();
    if bytes.len() >= 3 && bytes[0] == b'/' && bytes[1].is_ascii_alphabetic() {
        let after_flag = &rest[2..];
        if after_flag.chars().next().is_some_and(char::is_whitespace) {
            rest = after_flag.trim_start();
        }
    }
    let rest = rest.trim_end();
    let rest = rest.strip_prefix('"').unwrap_or(rest);
    let (lhs, rhs) = rest.split_once('=')?;
    let name = lhs.trim_end();
    if name.is_empty() || name.contains(['=', '"', ' ']) {
        return None;
    }
    let value = rhs.strip_suffix('"').unwrap_or(rhs);
    Some((name.to_owned(), value.to_owned()))
}

#[derive(Debug, Clone, Copy)]
enum ShimToken<'a> {
    Quoted(&'a str),
    Bare(&'a str),
}

/// Tokenize a shim command body equivalently to `re.compile(r'"([^"]*)"|(\S+)')`.
fn tokenize_shim_body(body: &str) -> Vec<ShimToken<'_>> {
    let mut tokens = Vec::new();
    let mut idx = 0;
    let len = body.len();
    while idx < len {
        let rest = &body[idx..];
        let trimmed_len = rest.len() - rest.trim_start().len();
        idx += trimmed_len;
        if idx >= len {
            break;
        }
        let current = &body[idx..];
        if let Some(after_open) = current.strip_prefix('"')
            && let Some(close_rel) = after_open.find('"')
        {
            tokens.push(ShimToken::Quoted(&after_open[..close_rel]));
            idx += 1 + close_rel + 1;
            continue;
        }
        let end_rel = current.find(char::is_whitespace).unwrap_or(current.len());
        tokens.push(ShimToken::Bare(&current[..end_rel]));
        idx += end_rel;
    }
    tokens
}

/// Expand `%~dp0` and `%dp0%` inside a shim token, failing on any other
/// `%NAME%` variable reference.
fn expand_shim_token(token: &str, shim_dir: &str) -> Result<String, ()> {
    let mut out = String::with_capacity(token.len());
    let bytes = token.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let after = &token[i + 1..];
            if let Some(rem) = after.strip_prefix("~dp0") {
                out.push_str(shim_dir);
                i += 1 + 4;
                if rem.starts_with('%') {
                    i += 1;
                }
                continue;
            }
            if after
                .as_bytes()
                .first()
                .is_some_and(|&b| b.is_ascii_alphabetic() || b == b'_')
            {
                let mut end = 1;
                let after_bytes = after.as_bytes();
                while end < after_bytes.len()
                    && (after_bytes[end].is_ascii_alphanumeric() || after_bytes[end] == b'_')
                {
                    end += 1;
                }
                let name = &after[..end];
                if name == "dp0" {
                    out.push_str(shim_dir);
                    i += 1 + end;
                    if after_bytes.get(end) == Some(&b'%') {
                        i += 1;
                    }
                    continue;
                }
                return Err(());
            }
        }
        if let Some(ch) = token[i..].chars().next() {
            out.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    if out.contains(shim_dir) {
        Ok(normpath_expanded(&out))
    } else {
        Ok(out)
    }
}

/// Lexically normalize an expanded shim path (collapsing `\\` / `//`, `.`, and
/// `..`) while preserving the host filesystem separator so resolved paths remain
/// valid on both Windows and POSIX hosts running Windows-mode unit tests.
fn normpath_expanded(path: &str) -> String {
    let use_backslash = cfg!(windows) || is_windows_drive_or_unc(path);
    let sep = if use_backslash { '\\' } else { '/' };

    let (prefix, rest) = split_normpath_prefix(path, use_backslash);
    let mut comps: Vec<&str> = Vec::new();
    let is_rooted = !prefix.is_empty();

    for part in rest.split(['\\', '/']) {
        if part.is_empty() || part == "." {
            continue;
        }
        if part == ".." {
            if let Some(&last) = comps.last()
                && last != ".."
            {
                comps.pop();
            } else if !is_rooted {
                comps.push("..");
            }
        } else {
            comps.push(part);
        }
    }

    let mut out = prefix;
    for (idx, comp) in comps.iter().enumerate() {
        if idx > 0 {
            out.push(sep);
        }
        out.push_str(comp);
    }
    if out.is_empty() { ".".to_owned() } else { out }
}

fn is_windows_drive_or_unc(path: &str) -> bool {
    let b = path.as_bytes();
    (b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':') || path.starts_with(r"\\")
}

fn split_normpath_prefix(path: &str, use_backslash: bool) -> (String, &str) {
    let b = path.as_bytes();
    if use_backslash {
        // Extended-length UNC (`\\?\UNC\server\share\`) or drive (`\\?\C:\`).
        if let Some(after_ext_unc) = path.strip_prefix(r"\\?\UNC\") {
            let mut parts = after_ext_unc.splitn(3, ['\\', '/']);
            if let (Some(server), Some(share)) = (parts.next(), parts.next())
                && !server.is_empty()
                && !share.is_empty()
            {
                let rest = parts.next().unwrap_or("");
                return (format!(r"\\?\UNC\{server}\{share}\"), rest);
            }
            return (r"\\?\UNC\".to_owned(), after_ext_unc);
        }
        if let Some(after_ext) = path.strip_prefix(r"\\?\") {
            let eb = after_ext.as_bytes();
            if eb.len() >= 2 && eb[0].is_ascii_alphabetic() && eb[1] == b':' {
                let after_drive = &after_ext[2..];
                if let Some(rest) = after_drive.strip_prefix(['\\', '/']) {
                    return (format!(r"\\?\{}\", &after_ext[..2]), rest);
                }
                return (format!(r"\\?\{}", &after_ext[..2]), after_drive);
            }
            return (r"\\?\".to_owned(), after_ext);
        }
        if let Some(after_unc) = path.strip_prefix(r"\\") {
            let mut parts = after_unc.splitn(3, ['\\', '/']);
            if let (Some(server), Some(share)) = (parts.next(), parts.next())
                && !server.is_empty()
                && !share.is_empty()
            {
                let rest = parts.next().unwrap_or("");
                return (format!(r"\\{server}\{share}\"), rest);
            }
            return (r"\\".to_owned(), after_unc);
        }
        if b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':' {
            let after_drive = &path[2..];
            if let Some(rest) = after_drive.strip_prefix(['\\', '/']) {
                return (format!("{}\\", &path[..2]), rest);
            }
            return (path[..2].to_owned(), after_drive);
        }
        if let Some(rest) = path.strip_prefix(['\\', '/']) {
            return ("\\".to_owned(), rest);
        }
        (String::new(), path)
    } else if let Some(rest) = path.strip_prefix('/') {
        ("/".to_owned(), rest)
    } else {
        (String::new(), path)
    }
}

// ── Interpreter blocklist & disguised-interpreter digest check ───────────────

fn program_names(path: &Path, on_windows: bool) -> HashSet<String> {
    let mut names = HashSet::new();
    let raw = path.to_string_lossy();
    names.insert(basename_stem_and_ext_lower(&raw, on_windows).0);
    if let Ok(real) = std::fs::canonicalize(path) {
        let real_str = real.to_string_lossy();
        names.insert(basename_stem_and_ext_lower(&real_str, on_windows).0);
    }
    names
}

fn sha256_file(path: &Path) -> io::Result<[u8; 32]> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buf)?;
        if read == 0 {
            break;
        }
        hasher.update(&buf[..read]);
    }
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    Ok(out)
}

/// Lazy size-indexed SHA-256 catalog of known interpreter binaries.
#[derive(Debug, Default)]
pub(crate) struct InterpreterCatalog {
    paths_by_size: HashMap<u64, Vec<PathBuf>>,
    digests_by_size: HashMap<u64, HashSet<[u8; 32]>>,
}

impl InterpreterCatalog {
    pub(crate) fn from_paths(paths: impl IntoIterator<Item = PathBuf>) -> Self {
        let mut paths_by_size: HashMap<u64, Vec<PathBuf>> = HashMap::new();
        let mut seen = HashSet::new();
        for item in paths {
            if !seen.insert(item.clone()) {
                continue;
            }
            if let Ok(meta) = std::fs::metadata(&item)
                && meta.is_file()
            {
                paths_by_size.entry(meta.len()).or_default().push(item);
            }
        }
        Self {
            paths_by_size,
            digests_by_size: HashMap::new(),
        }
    }

    fn discover_host_windows() -> Self {
        let system_root = std::env::var("SystemRoot").unwrap_or_else(|_| r"C:\Windows".to_owned());
        let roots = [
            Path::new(&system_root).join("System32"),
            Path::new(&system_root).join("SysWOW64"),
            Path::new(&system_root)
                .join("System32")
                .join("WindowsPowerShell")
                .join("v1.0"),
        ];
        let mut found = Vec::new();
        let pathext = env_pathext();
        let env_path = std::env::var_os("PATH");
        let lookup_env = LookupEnv::host(env_path.as_deref(), pathext.as_deref());
        for name in INTERPRETER_PROGRAMS {
            for ext in DIRECT_EXECUTABLE_EXTENSIONS {
                for root in &roots {
                    let candidate = root.join(format!("{name}{ext}"));
                    if candidate.is_file() {
                        found.push(candidate);
                    }
                }
            }
            if let Some(located) = which_with(name, &lookup_env) {
                let located_str = located.to_string_lossy();
                if path_ext_lower(&located_str, true)
                    .as_deref()
                    .is_some_and(|ext| DIRECT_EXECUTABLE_EXTENSIONS.contains(&ext))
                {
                    found.push(located);
                }
            }
        }
        Self::from_paths(found)
    }

    fn matches_disguised(&mut self, path: &Path) -> bool {
        let Ok(meta) = std::fs::metadata(path) else {
            return true;
        };
        let size = meta.len();
        if !self.digests_by_size.contains_key(&size) {
            let Some(items) = self.paths_by_size.remove(&size) else {
                return false;
            };
            let mut bucket = HashSet::new();
            for item in items {
                if let Ok(digest) = sha256_file(&item) {
                    bucket.insert(digest);
                }
            }
            if bucket.is_empty() {
                return false;
            }
            self.digests_by_size.insert(size, bucket);
        }
        let Some(known) = self.digests_by_size.get(&size) else {
            return false;
        };
        match sha256_file(path) {
            Ok(digest) => known.contains(&digest),
            Err(_) => true,
        }
    }
}

static HOST_INTERPRETERS: OnceLock<Mutex<InterpreterCatalog>> = OnceLock::new();

fn is_disguised_interpreter(
    path: &Path,
    env: &LookupEnv<'_>,
    override_catalog: Option<&Mutex<InterpreterCatalog>>,
) -> bool {
    if let Some(catalog) = override_catalog {
        let mut guard = catalog.lock().unwrap_or_else(|e| e.into_inner());
        return guard.matches_disguised(path);
    }
    if !env.check_disguised_interpreters || !IS_WINDOWS {
        return false;
    }
    let catalog =
        HOST_INTERPRETERS.get_or_init(|| Mutex::new(InterpreterCatalog::discover_host_windows()));
    let mut guard = catalog.lock().unwrap_or_else(|e| e.into_inner());
    guard.matches_disguised(path)
}

pub(crate) fn is_direct_executable_with(
    path: &Path,
    env: &LookupEnv<'_>,
    override_catalog: Option<&Mutex<InterpreterCatalog>>,
) -> bool {
    let path_str = path.to_string_lossy();
    let is_direct_ext = path_ext_lower(&path_str, env.on_windows)
        .as_deref()
        .is_some_and(|ext| DIRECT_EXECUTABLE_EXTENSIONS.contains(&ext));
    if !is_direct_ext {
        return false;
    }
    let names = program_names(path, env.on_windows);
    if names
        .iter()
        .any(|name| INTERPRETER_PROGRAMS.contains(&name.as_str()))
    {
        return false;
    }
    if !path.is_file() {
        return false;
    }
    !is_disguised_interpreter(path, env, override_catalog)
}

fn resolve_shim_program(token: &str, env: &LookupEnv<'_>) -> Option<String> {
    if has_path_separator_on(token, env.on_windows) {
        let p = Path::new(token);
        return is_executable_file_with(p, env).then(|| token.to_owned());
    }
    if CMD_BUILTINS.contains(&token.to_ascii_lowercase().as_str()) {
        return None;
    }
    which_with(token, env).map(|p| p.to_string_lossy().into_owned())
}

fn shim_forward(shim: &Path, env: &LookupEnv<'_>) -> Option<Vec<String>> {
    let lines = read_shim(shim)?;
    let abs_shim = std::path::absolute(shim).ok()?;
    let parent = abs_shim.parent()?;
    let mut shim_dir = parent.to_string_lossy().into_owned();
    let sep = std::path::MAIN_SEPARATOR;
    if !shim_dir.ends_with(sep) {
        shim_dir.push(sep);
    }

    let mut variables: HashMap<String, String> = HashMap::new();
    let mut candidates: Vec<Vec<String>> = Vec::new();
    let mut has_else = false;

    for raw in lines {
        let line = raw.trim_start_matches('@').trim();
        if line.is_empty() || is_shim_noise(line) {
            has_else = has_else || is_shim_else_line(line);
            continue;
        }
        if let Some((name, value)) = parse_set_line(line) {
            let lower = name.to_ascii_lowercase();
            if !SHIM_HARMLESS_SET.contains(&lower.as_str()) {
                return None;
            }
            if lower == "_prog" {
                variables.insert(
                    "_prog".to_owned(),
                    value.trim().trim_matches('"').to_owned(),
                );
            }
            continue;
        }
        if !line.ends_with("%*") {
            return None;
        }
        // npm: `endLocal & goto #_undefined_# 2>NUL || title %COMSPEC% & "%_prog%" ... %*`
        let command = if line.contains("\"%_prog%\"") {
            line.rsplit_once(" & ").map_or(line, |(_, rhs)| rhs)
        } else {
            line
        };
        let body = command.strip_suffix("%*")?.trim_end();
        let mut tokens = Vec::new();
        for tok in tokenize_shim_body(body) {
            let raw_tok = match tok {
                ShimToken::Quoted(q) => q,
                ShimToken::Bare(b) => {
                    if !is_batch_safe_argument(b) {
                        return None;
                    }
                    b
                }
            };
            match expand_shim_token(raw_tok, &shim_dir) {
                Ok(expanded) => tokens.push(expanded),
                Err(()) => {
                    if raw_tok.trim_matches('"') != "%_prog%" {
                        return None;
                    }
                    tokens.push("%_prog%".to_owned());
                }
            }
        }
        if tokens.is_empty()
            || tokens
                .iter()
                .filter(|t| t.as_str() != "%_prog%")
                .any(|t| t.contains('%'))
        {
            return None;
        }
        candidates.push(tokens);
    }

    if candidates.is_empty() || (candidates.len() > 1 && !has_else) {
        return None;
    }

    for tokens in candidates {
        let program_token = &tokens[0];
        let options: Vec<String> = if program_token == "%_prog%" {
            vec![
                parent.join("node.exe").to_string_lossy().into_owned(),
                variables.get("_prog").cloned().unwrap_or_default(),
            ]
        } else {
            vec![program_token.clone()]
        };
        for option in options {
            if option.is_empty() || option.contains('%') {
                continue;
            }
            if let Some(program) = resolve_shim_program(&option, env) {
                let mut out = Vec::with_capacity(tokens.len());
                out.push(program);
                out.extend_from_slice(&tokens[1..]);
                return Some(out);
            }
        }
    }

    None
}

fn cycle_key(path: &Path, on_windows: bool) -> String {
    let abs = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let text = abs.to_string_lossy();
    let normalized = normpath_expanded(&text);
    if on_windows {
        normalized.replace('/', "\\").to_ascii_lowercase()
    } else {
        normalized
    }
}

fn unwrap_shim_chain_with(
    path: &Path,
    env: &LookupEnv<'_>,
    override_catalog: Option<&Mutex<InterpreterCatalog>>,
) -> Option<(Vec<String>, usize)> {
    let mut current = path.to_string_lossy().into_owned();
    let mut fixed: Vec<String> = Vec::new();
    let mut hops: usize = 0;
    let mut seen: HashSet<String> = HashSet::new();

    while is_batch_file(&current, env.on_windows) {
        hops += 1;
        let key = cycle_key(Path::new(&current), env.on_windows);
        if hops > SHIM_MAX_DEPTH || !seen.insert(key) {
            return None;
        }
        let forward = shim_forward(Path::new(&current), env)?;
        let mut iter = forward.into_iter();
        current = iter.next()?;
        let mut next_fixed: Vec<String> = iter.collect();
        next_fixed.extend(fixed);
        fixed = next_fixed;
    }

    if hops == 0 || !is_direct_executable_with(Path::new(&current), env, override_catalog) {
        return None;
    }

    let mut target = Vec::with_capacity(1 + fixed.len());
    target.push(current);
    target.extend(fixed);
    Some((target, hops))
}

pub(crate) fn cmd_shim_target_with(
    path: &Path,
    env: &LookupEnv<'_>,
    override_catalog: Option<&Mutex<InterpreterCatalog>>,
) -> Option<Vec<String>> {
    unwrap_shim_chain_with(path, env, override_catalog).map(|(target, _)| target)
}

fn require_batch_safe_arguments(
    program: &str,
    arguments: &[String],
) -> Result<(), UnsafeBatchLaunchError> {
    let unsafe_count = arguments
        .iter()
        .filter(|arg| !is_batch_safe_argument(arg))
        .count();
    if unsafe_count > 0 {
        return Err(UnsafeBatchLaunchError::new(format!(
            "refusing to run batch file {program:?} on Windows: {unsafe_count} \
             argument(s) contain characters cmd.exe would interpret (such as \
             % ^ & | < > \" or newlines). Point the setting at the real \
             executable (.exe) or its script instead of the .cmd/.bat wrapper."
        )));
    }
    Ok(())
}

pub(crate) fn launch_argv_with(
    argv: &[String],
    env: &LookupEnv<'_>,
    override_catalog: Option<&Mutex<InterpreterCatalog>>,
) -> Result<Vec<String>, UnsafeBatchLaunchError> {
    if !env.on_windows || argv.is_empty() {
        return Ok(argv.to_vec());
    }
    let mut program = argv[0].clone();
    if !has_path_separator_on(&program, true) {
        if let Some(found) = which_with(&program, env) {
            program = found.to_string_lossy().into_owned();
        }
    } else if let Some(resolved) = resolve_executable_path_with(Path::new(&program), env) {
        program = resolved.to_string_lossy().into_owned();
    }

    if !is_batch_file(&program, true) {
        let mut out = Vec::with_capacity(argv.len());
        out.push(program);
        out.extend_from_slice(&argv[1..]);
        return Ok(out);
    }

    if let Some((target, hops)) = unwrap_shim_chain_with(Path::new(&program), env, override_catalog)
    {
        // Re-verify the unwrapped target is still a direct executable before
        // passing caller arguments unvetted.
        if !is_direct_executable_with(Path::new(&target[0]), env, override_catalog) {
            return Err(UnsafeBatchLaunchError::new(format!(
                "refusing to unwrap batch file {program:?}: it forwards to {:?}, \
                 which is not a directly launchable program",
                target[0]
            )));
        }
        if hops > 1 {
            // Multi-hop batch chains require literal batch-safe arguments with
            // no fallback to cmd.exe.
            require_batch_safe_arguments(&program, &argv[1..])?;
        }
        let mut out = Vec::with_capacity(target.len() + argv.len() - 1);
        out.extend(target);
        out.extend_from_slice(&argv[1..]);
        return Ok(out);
    }

    if !is_batch_safe_program(&program) {
        return Err(UnsafeBatchLaunchError::new(format!(
            "refusing to run batch file {program:?}: its path contains characters \
             cmd.exe would interpret"
        )));
    }
    require_batch_safe_arguments(&program, &argv[1..])?;
    let mut out = Vec::with_capacity(argv.len());
    out.push(program);
    out.extend_from_slice(&argv[1..]);
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::fs;
    use std::path::Path;

    use super::*;

    fn win_env<'a>(path: Option<&'a OsStr>, pathext: Option<&'a str>) -> LookupEnv<'a> {
        LookupEnv {
            on_windows: true,
            path,
            pathext,
            check_disguised_interpreters: false,
        }
    }

    fn posix_env<'a>(path: Option<&'a OsStr>) -> LookupEnv<'a> {
        LookupEnv {
            on_windows: false,
            path,
            pathext: None,
            check_disguised_interpreters: false,
        }
    }

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|v| (*v).to_owned()).collect()
    }

    fn write_chain(dir: &Path, hops: usize) -> (PathBuf, PathBuf) {
        let exe = dir.join("tool.exe");
        fs::write(&exe, b"MZ").unwrap();
        for idx in 1..=hops {
            let body = if idx == hops {
                format!("@\"%~dp0tool.exe\" --from-{idx} %*\r\n")
            } else {
                format!("@\"%~dp0s{}.cmd\" --from-{idx} %*\r\n", idx + 1)
            };
            fs::write(dir.join(format!("s{idx}.cmd")), body).unwrap();
        }
        (dir.join("s1.cmd"), exe)
    }

    #[test]
    fn error_converts_cleanly_to_and_from_io_error() {
        let err = UnsafeBatchLaunchError::new("unsafe batch argument");
        assert_eq!(err.message(), "unsafe batch argument");
        assert_eq!(err.to_string(), "unsafe batch argument");

        let io_err: io::Error = err.clone().into();
        assert_eq!(io_err.kind(), io::ErrorKind::Other);
        assert_eq!(io_err.to_string(), "unsafe batch argument");

        let back: UnsafeBatchLaunchError = io_err.into();
        assert_eq!(back, err);
    }

    #[test]
    fn path_separator_detection_matches_platform() {
        assert!(!has_path_separator_on("codex", false));
        assert!(has_path_separator_on("bin/codex", false));
        assert!(!has_path_separator_on(r"bin\codex", false));

        assert!(!has_path_separator_on("codex", true));
        assert!(has_path_separator_on("bin/codex", true));
        assert!(has_path_separator_on(r"bin\codex", true));
        assert!(has_path_separator("bin/codex"));
        assert!(!has_path_separator("codex"));
    }

    #[test]
    fn pathext_filters_and_orders_launchable_extensions() {
        assert_eq!(
            launchable_extensions_from(None),
            vec![".com", ".exe", ".bat", ".cmd"]
        );
        assert_eq!(
            launchable_extensions_from(Some(".JS;.VBS;.PS1")),
            vec![".com", ".exe", ".bat", ".cmd"]
        );
        assert_eq!(
            launchable_extensions_from(Some(" .CMD ; .JS ; .EXE ; .cmd ; .BAT ")),
            vec![".cmd", ".exe", ".bat"]
        );
    }

    #[test]
    fn batch_safe_character_classes_enforce_batbadbut_rules() {
        for safe in [
            "",
            "hello",
            "--flag",
            "v1.2_3+beta",
            r"C:\some path\file.txt",
            "user@host:~/#1[0]{a}'x'\t",
            "中文参数",
        ] {
            assert!(is_batch_safe_argument(safe), "expected safe: {safe:?}");
            assert!(
                is_batch_safe_program(safe),
                "expected safe program: {safe:?}"
            );
        }

        // Parentheses are allowed in program paths (`Program Files (x86)`) but
        // refused in arguments.
        assert!(!is_batch_safe_argument(r"C:\Program Files (x86)\tool.cmd"));
        assert!(is_batch_safe_program(r"C:\Program Files (x86)\tool.cmd"));

        for unsafe_arg in [
            "a&calc",
            "%PATH%",
            "!DELAYED!",
            "a^b",
            "a|b",
            "a<b",
            "a>b",
            r#"x"y"#,
            "a,b",
            "a;b",
            "a=b",
            "l1\nl2",
            "l1\rl2",
            "nul\0byte",
            "\x07bell",
        ] {
            assert!(
                !is_batch_safe_argument(unsafe_arg),
                "expected unsafe arg: {unsafe_arg:?}"
            );
            assert!(
                !is_batch_safe_program(unsafe_arg),
                "expected unsafe program: {unsafe_arg:?}"
            );
        }
    }

    #[test]
    fn non_windows_launch_keeps_argv_untouched() {
        let env = posix_env(None);
        let argv = s(&[
            "/explicit/missing/tool",
            "",
            r#"q"uote"#,
            "a&b",
            "line\nbreak",
        ]);
        assert_eq!(launch_argv_with(&argv, &env, None).unwrap(), argv);
        assert_eq!(
            launch_argv_with(&[], &env, None).unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn windows_extensionless_and_script_host_files_are_not_launchable() {
        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("grok");
        fs::write(&plain, "#!/bin/sh\n").unwrap();
        let js = dir.path().join("grok.js");
        fs::write(&js, "// not launchable\n").unwrap();
        let ps1 = dir.path().join("grok.ps1");
        fs::write(&ps1, "Write-Host hi\n").unwrap();

        let path_val = OsString::from(dir.path());
        let env = win_env(Some(&path_val), Some(".COM;.EXE;.BAT;.CMD;.JS;.PS1"));
        assert!(!is_executable_file_with(&plain, &env));
        assert!(!is_executable_file_with(&js, &env));
        assert!(!is_executable_file_with(&ps1, &env));
        assert_eq!(resolve_executable_path_with(&plain, &env), None);
        assert_eq!(resolve_executable_path_with(&js, &env), None);
        assert_eq!(which_with("grok", &env), None);
        assert_eq!(which_with(&plain.to_string_lossy(), &env), None);

        let cmd = dir.path().join("grok.cmd");
        fs::write(&cmd, "@echo off\r\n").unwrap();
        assert!(is_executable_file_with(&cmd, &env));
        assert_eq!(
            resolve_executable_path_with(&plain, &env),
            Some(cmd.clone())
        );
        assert_eq!(which_with("grok", &env), Some(cmd));
    }

    #[test]
    fn windows_which_skips_script_hosts_relative_dirs_and_normalizes_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("first");
        let second = dir.path().join("second");
        fs::create_dir_all(&first).unwrap();
        fs::create_dir_all(&second).unwrap();
        fs::write(first.join("tool.js"), "// js").unwrap();
        fs::write(first.join("tool.vbs"), "' vbs").unwrap();
        fs::write(second.join("tool.cmd"), "@echo off\r\n").unwrap();

        // Include relative entries (`.` and `first`) plus quoted absolute path.
        let path_str = format!(
            ".;relative_dir;\"{}\";{}",
            first.display(),
            second.display()
        );
        let path_os = OsString::from(path_str);
        let env = win_env(Some(&path_os), Some(".COM;.EXE;.BAT;.CMD;.JS;.VBS"));
        let found = which_with("tool", &env).unwrap();
        assert_eq!(found, second.join("tool.cmd"));
        assert!(found.to_string_lossy().ends_with(".cmd"));

        // Relative-only PATH never matches bare commands.
        let rel_os = OsString::from(".;bin");
        let rel_env = win_env(Some(&rel_os), None);
        assert_eq!(which_with("tool", &rel_env), None);
    }

    #[test]
    fn windows_npm_cmd_shim_unwraps_local_node_and_passes_tricky_args() {
        let dir = tempfile::tempdir().unwrap();
        let shim_dir = dir.path().join("npm");
        let script = shim_dir
            .join("node_modules")
            .join("@scope")
            .join("tool")
            .join("bin")
            .join("tool.js");
        fs::create_dir_all(script.parent().unwrap()).unwrap();
        fs::write(&script, "").unwrap();
        let node = shim_dir.join("node.exe");
        fs::write(&node, b"MZ").unwrap();

        let shim = shim_dir.join("tool.cmd");
        fs::write(
            &shim,
            "@ECHO off\r\nGOTO start\r\n:find_dp0\r\nSET dp0=%~dp0\r\nEXIT /b\r\n\
             :start\r\nSETLOCAL\r\nCALL :find_dp0\r\n\r\n\
             IF EXIST \"%dp0%\\node.exe\" (\r\n  SET \"_prog=%dp0%\\node.exe\"\r\n\
             ) ELSE (\r\n  SET \"_prog=node\"\r\n  SET PATHEXT=%PATHEXT:;.JS;=;%\r\n)\r\n\r\n\
             endLocal & goto #_undefined_# 2>NUL || title %COMSPEC% & \
             \"%_prog%\"  \"%dp0%\\node_modules\\@scope\\tool\\bin\\tool.js\" %*\r\n",
        )
        .unwrap();

        let env = win_env(None, None);
        assert_eq!(
            cmd_shim_target_with(&shim, &env, None),
            Some(vec![
                node.to_string_lossy().into_owned(),
                script.to_string_lossy().into_owned(),
            ])
        );
        let argv = vec![shim.to_string_lossy().into_owned(), "a&b".to_owned()];
        assert_eq!(
            launch_argv_with(&argv, &env, None).unwrap(),
            vec![
                node.to_string_lossy().into_owned(),
                script.to_string_lossy().into_owned(),
                "a&b".to_owned(),
            ]
        );
    }

    #[test]
    fn windows_legacy_if_exist_shim_falls_back_to_path_node() {
        let dir = tempfile::tempdir().unwrap();
        let shim_dir = dir.path().join("npm");
        let nodejs = dir.path().join("nodejs");
        fs::create_dir_all(&shim_dir).unwrap();
        fs::create_dir_all(&nodejs).unwrap();
        let node = nodejs.join("node.exe");
        fs::write(&node, b"MZ").unwrap();

        let shim = shim_dir.join("tool.cmd");
        fs::write(
            &shim,
            "@IF EXIST \"%~dp0\\node.exe\" (\r\n\
             \"%~dp0\\node.exe\"  \"%~dp0\\node_modules\\tool\\cli.js\" %*\r\n\
             ) ELSE (\r\n  @SETLOCAL\r\n  @SET PATHEXT=%PATHEXT:;.JS;=;%\r\n\
             node  \"%~dp0\\node_modules\\tool\\cli.js\" %*\r\n)\r\n",
        )
        .unwrap();

        let path_os = OsString::from(&nodejs);
        let env = win_env(Some(&path_os), None);
        let target = cmd_shim_target_with(&shim, &env, None).unwrap();
        assert_eq!(PathBuf::from(&target[0]), node);
        assert_eq!(
            PathBuf::from(&target[1]),
            shim_dir.join("node_modules").join("tool").join("cli.js")
        );
    }

    #[test]
    fn non_forwarding_batch_files_are_not_unwrapped() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("tool.exe"), b"MZ").unwrap();
        let env = win_env(None, None);

        let bodies = [
            "@echo off\r\nset SECRET_MODE=1\r\n\"%~dp0tool.exe\" %*\r\n",
            "@\"%~dp0tool.exe\" %* > out.txt\r\n",
            "@\"%~dp0tool.exe\" %* | findstr x\r\n",
            "@\"%~dp0tool.exe\" %USERPROFILE% %*\r\n",
            "@\"%~dp0tool.exe\" %1\r\n",
            "@echo hi\r\n",
            "@echo %*\r\n",
            // Two forwarding lines without IF ... ELSE would execute both.
            "@\"%~dp0tool.exe\" --first %*\r\n@\"%~dp0tool.exe\" --second %*\r\n",
            // Unclosed quote.
            "@\"%~dp0tool.exe %*\r\n",
        ];

        for (i, body) in bodies.iter().enumerate() {
            let shim = dir.path().join(format!("wrap_{i}.cmd"));
            fs::write(&shim, body).unwrap();
            assert_eq!(
                cmd_shim_target_with(&shim, &env, None),
                None,
                "case {i} must not unwrap: {body:?}"
            );
        }

        // Oversized (> 64 KiB) and NUL-containing shims are refused.
        let big = dir.path().join("big.cmd");
        let mut big_data = vec![b' '; SHIM_MAX_BYTES + 1];
        big_data.extend_from_slice(b"\r\n@\"%~dp0tool.exe\" %*\r\n");
        fs::write(&big, big_data).unwrap();
        assert_eq!(cmd_shim_target_with(&big, &env, None), None);

        let nul = dir.path().join("nul.cmd");
        fs::write(&nul, b"@\"%~dp0tool.exe\" %*\0\r\n").unwrap();
        assert_eq!(cmd_shim_target_with(&nul, &env, None), None);
    }

    #[test]
    fn non_ascii_and_bom_shims_return_none_without_panicking() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("tool.exe"), b"MZ").unwrap();
        let env = win_env(None, None);

        let cases = [
            ("bom.cmd", "\u{feff}@echo off\r\n\"%~dp0tool.exe\" %*\r\n"),
            ("cjk_line.cmd", "中文测试\r\n"),
            ("cjk_else.cmd", ")中文\r\n"),
            ("cjk_after_paren.cmd", ") 中文 (\r\n"),
        ];

        for (name, body) in cases {
            let shim = dir.path().join(name);
            fs::write(&shim, body).unwrap();
            assert_eq!(
                cmd_shim_target_with(&shim, &env, None),
                None,
                "{name} must return None without panicking"
            );
            assert!(
                launch_argv_with(
                    &[shim.to_string_lossy().into_owned(), "a&calc".to_owned()],
                    &env,
                    None
                )
                .is_err(),
                "{name} must still refuse unsafe batch args"
            );
        }
    }

    #[test]
    fn interpreter_and_script_targets_are_never_unwrapped() {
        let dir = tempfile::tempdir().unwrap();
        for name in INTERPRETER_PROGRAMS {
            fs::write(dir.path().join(format!("{name}.exe")), b"MZ").unwrap();
        }
        fs::write(dir.path().join("command.com"), b"MZ").unwrap();
        for script in [
            "inner.bat",
            "inner.cmd",
            "inner.ps1",
            "inner.vbs",
            "inner.js",
        ] {
            fs::write(dir.path().join(script), "@echo %*\r\n").unwrap();
        }

        let path_os = OsString::from(dir.path());
        let env = win_env(Some(&path_os), None);

        for name in INTERPRETER_PROGRAMS {
            let exe = dir.path().join(format!("{name}.exe"));
            assert!(
                !is_direct_executable_with(&exe, &env, None),
                "interpreter {name} must not be direct executable"
            );
            let shim = dir.path().join(format!("call_{name}.cmd"));
            fs::write(&shim, format!("@\"{}\" /c %*\r\n", exe.display())).unwrap();
            assert_eq!(cmd_shim_target_with(&shim, &env, None), None, "{name}");
            let err = launch_argv_with(
                &[shim.to_string_lossy().into_owned(), "a&calc".to_owned()],
                &env,
                None,
            )
            .unwrap_err();
            assert!(err.message().contains(&format!("call_{name}.cmd")));
            // Literal arguments remain permitted via the vetted batch path.
            let safe = launch_argv_with(
                &[shim.to_string_lossy().into_owned(), "x".to_owned()],
                &env,
                None,
            )
            .unwrap();
            assert_eq!(
                safe,
                vec![shim.to_string_lossy().into_owned(), "x".to_owned()]
            );
        }

        for script in [
            "inner.bat",
            "inner.cmd",
            "inner.ps1",
            "inner.vbs",
            "inner.js",
        ] {
            let target = dir.path().join(script);
            assert!(!is_direct_executable_with(&target, &env, None), "{script}");
            let shim = dir.path().join(format!("to_{script}.cmd"));
            fs::write(&shim, format!("@\"%~dp0{script}\" %*\r\n")).unwrap();
            assert_eq!(cmd_shim_target_with(&shim, &env, None), None, "{script}");
            assert!(
                launch_argv_with(
                    &[shim.to_string_lossy().into_owned(), "a&calc".to_owned()],
                    &env,
                    None
                )
                .is_err()
            );
        }

        // Bare interpreter names resolved via PATH are also refused.
        let bare_cmd = dir.path().join("bare_cmd.cmd");
        fs::write(&bare_cmd, "@cmd.exe /c \"%~dp0inner.cmd\" %*\r\n").unwrap();
        assert_eq!(cmd_shim_target_with(&bare_cmd, &env, None), None);
        assert!(
            launch_argv_with(
                &[
                    bare_cmd.to_string_lossy().into_owned(),
                    r#"a" & echo PWNED > pwned.txt & ""#.to_owned()
                ],
                &env,
                None
            )
            .is_err()
        );
    }

    #[test]
    fn disguised_interpreter_copy_is_refused_by_size_and_sha256() {
        let dir = tempfile::tempdir().unwrap();
        let fake_sys = dir.path().join("sys");
        fs::create_dir_all(&fake_sys).unwrap();
        let real_cmd = fake_sys.join("cmd.exe");
        let cmd_bytes = b"MZ-simulated-cmd-interpreter-binary-payload-0123456789";
        fs::write(&real_cmd, cmd_bytes).unwrap();

        let disguised = dir.path().join("notcmd.exe");
        fs::write(&disguised, cmd_bytes).unwrap();

        let mut mutated = cmd_bytes.to_vec();
        let last = mutated.len() - 1;
        mutated[last] ^= 0xFF;
        let lookalike = dir.path().join("tool.exe");
        fs::write(&lookalike, &mutated).unwrap();

        let catalog = Mutex::new(InterpreterCatalog::from_paths([real_cmd]));
        let env = win_env(None, None);

        assert!(!is_direct_executable_with(&disguised, &env, Some(&catalog)));
        assert!(is_direct_executable_with(&lookalike, &env, Some(&catalog)));

        let shim = dir.path().join("run_disguised.cmd");
        fs::write(&shim, format!("@\"{}\" /c %*\r\n", disguised.display())).unwrap();
        assert_eq!(cmd_shim_target_with(&shim, &env, Some(&catalog)), None);
        assert!(
            launch_argv_with(
                &[
                    shim.to_string_lossy().into_owned(),
                    "a&echo PWNED>pwned.txt".to_owned()
                ],
                &env,
                Some(&catalog)
            )
            .is_err()
        );
    }

    #[test]
    fn chained_shims_respect_depth_cap_cycle_guard_and_multi_hop_arg_vetting() {
        let dir = tempfile::tempdir().unwrap();
        let env = win_env(None, None);

        // 1-hop shim passes tricky arguments unvetted directly to the .exe.
        let one_dir = dir.path().join("h1");
        fs::create_dir_all(&one_dir).unwrap();
        let (outer1, exe1) = write_chain(&one_dir, 1);
        let tricky = r#"a" & echo PWNED > pwned.txt & ""#;
        assert_eq!(
            cmd_shim_target_with(&outer1, &env, None),
            Some(vec![
                exe1.to_string_lossy().into_owned(),
                "--from-1".to_owned(),
            ])
        );
        assert_eq!(
            launch_argv_with(
                &[outer1.to_string_lossy().into_owned(), tricky.to_owned()],
                &env,
                None
            )
            .unwrap(),
            vec![
                exe1.to_string_lossy().into_owned(),
                "--from-1".to_owned(),
                tricky.to_owned(),
            ]
        );

        // 2-hop and 3-hop chains unwrap (inner fixed args before outer) but
        // require literal batch-safe arguments with no cmd.exe fallback.
        for hops in [2usize, 3usize] {
            let sub = dir.path().join(format!("h{hops}"));
            fs::create_dir_all(&sub).unwrap();
            let (outer, exe) = write_chain(&sub, hops);
            let mut expected = vec![exe.to_string_lossy().into_owned()];
            for i in (1..=hops).rev() {
                expected.push(format!("--from-{i}"));
            }
            assert_eq!(
                cmd_shim_target_with(&outer, &env, None),
                Some(expected.clone())
            );

            let mut expected_safe = expected.clone();
            expected_safe.extend(s(&["x", "v1.2"]));
            assert_eq!(
                launch_argv_with(
                    &[
                        outer.to_string_lossy().into_owned(),
                        "x".to_owned(),
                        "v1.2".to_owned()
                    ],
                    &env,
                    None
                )
                .unwrap(),
                expected_safe
            );

            for bad in [tricky, "%PATH%", "a|b", "x^y"] {
                assert!(
                    launch_argv_with(
                        &[outer.to_string_lossy().into_owned(), bad.to_owned()],
                        &env,
                        None
                    )
                    .is_err(),
                    "hops={hops} bad={bad:?}"
                );
            }
        }

        // Depth > SHIM_MAX_DEPTH (4 hops) is not unwrapped.
        let deep = dir.path().join("h4");
        fs::create_dir_all(&deep).unwrap();
        let (outer4, _exe4) = write_chain(&deep, SHIM_MAX_DEPTH + 1);
        assert_eq!(cmd_shim_target_with(&outer4, &env, None), None);
        assert!(
            launch_argv_with(
                &[outer4.to_string_lossy().into_owned(), "a&calc".to_owned()],
                &env,
                None
            )
            .is_err()
        );
        assert_eq!(
            launch_argv_with(
                &[outer4.to_string_lossy().into_owned(), "x".to_owned()],
                &env,
                None
            )
            .unwrap(),
            vec![outer4.to_string_lossy().into_owned(), "x".to_owned()]
        );

        // Self-referencing cycle terminates cleanly.
        let cyc = dir.path().join("cycle");
        fs::create_dir_all(&cyc).unwrap();
        let a = cyc.join("a.cmd");
        let b = cyc.join("b.cmd");
        fs::write(&a, "@\"%~dp0b.cmd\" %*\r\n").unwrap();
        fs::write(&b, "@\"%~dp0a.cmd\" %*\r\n").unwrap();
        assert_eq!(cmd_shim_target_with(&a, &env, None), None);
        assert!(
            launch_argv_with(
                &[a.to_string_lossy().into_owned(), "a&calc".to_owned()],
                &env,
                None
            )
            .is_err()
        );
    }

    #[test]
    fn unwrappable_batch_rejects_unsafe_program_path_but_allows_parentheses() {
        let dir = tempfile::tempdir().unwrap();
        let env = win_env(None, None);

        let paren_dir = dir.path().join("Program Files (x86)");
        fs::create_dir_all(&paren_dir).unwrap();
        let paren_bat = paren_dir.join("plain.bat");
        fs::write(&paren_bat, "@echo %*\r\n").unwrap();
        assert_eq!(
            launch_argv_with(
                &[paren_bat.to_string_lossy().into_owned(), "ok".to_owned()],
                &env,
                None
            )
            .unwrap(),
            vec![paren_bat.to_string_lossy().into_owned(), "ok".to_owned()]
        );

        let amp_dir = dir.path().join("a&b");
        fs::create_dir_all(&amp_dir).unwrap();
        let amp_bat = amp_dir.join("plain.bat");
        fs::write(&amp_bat, "@echo %*\r\n").unwrap();
        let err = launch_argv_with(
            &[amp_bat.to_string_lossy().into_owned(), "ok".to_owned()],
            &env,
            None,
        )
        .unwrap_err();
        assert!(err.message().contains("path contains characters"));
    }

    #[test]
    fn windows_bare_name_resolution_and_missing_fallback_in_launch_argv() {
        let dir = tempfile::tempdir().unwrap();
        let tool_exe = dir.path().join("mytool.exe");
        fs::write(&tool_exe, b"MZ").unwrap();
        let path_os = OsString::from(dir.path());
        let env = win_env(Some(&path_os), None);

        assert_eq!(
            launch_argv_with(&s(&["mytool", "a&b"]), &env, None).unwrap(),
            vec![tool_exe.to_string_lossy().into_owned(), "a&b".to_owned()]
        );
        assert_eq!(
            launch_argv_with(&s(&["no-such-tool", "x"]), &env, None).unwrap(),
            s(&["no-such-tool", "x"])
        );
    }

    #[test]
    fn windows_explicit_extensionless_path_resolves_and_unwraps_shim() {
        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("tools with spaces");
        fs::create_dir_all(&bin_dir).unwrap();
        let real_exe = bin_dir.join("real.exe");
        fs::write(&real_exe, b"MZ").unwrap();
        let shim = bin_dir.join("echoargs.cmd");
        fs::write(&shim, "@\"%~dp0real.exe\" --script %*\r\n").unwrap();

        // Explicit path without extension must resolve independent of PATH.
        let empty = dir.path().join("empty");
        fs::create_dir_all(&empty).unwrap();
        let path_os = OsString::from(&empty);
        let env = win_env(Some(&path_os), None);

        let extensionless = bin_dir.join("echoargs");
        let tricky = r#"a" & echo PWNED > pwned.txt & ""#;
        assert_eq!(
            launch_argv_with(
                &[
                    extensionless.to_string_lossy().into_owned(),
                    tricky.to_owned()
                ],
                &env,
                None
            )
            .unwrap(),
            vec![
                real_exe.to_string_lossy().into_owned(),
                "--script".to_owned(),
                tricky.to_owned(),
            ]
        );
    }

    #[test]
    fn shim_expansion_normpath_and_leading_dot_ext_edge_cases() {
        assert_eq!(
            basename_stem_and_ext_lower(".exe", true),
            (".exe".to_owned(), None)
        );
        assert_eq!(
            basename_stem_and_ext_lower("..cmd", true),
            ("..cmd".to_owned(), None)
        );
        assert_eq!(
            basename_stem_and_ext_lower(r"C:\dir.exe\tool", true),
            ("tool".to_owned(), None)
        );
        assert_eq!(
            basename_stem_and_ext_lower(r"C:\Windows\System32\CMD.EXE", true),
            ("cmd".to_owned(), Some(".exe".to_owned()))
        );
        assert_eq!(
            normpath_expanded(r"C:\npm\\node_modules\..\bin\.\node.exe"),
            r"C:\npm\bin\node.exe"
        );
        assert_eq!(
            normpath_expanded(r"\\server\share\dir\\sub\..\node.exe"),
            r"\\server\share\dir\node.exe"
        );
        assert_eq!(
            normpath_expanded(r"\\?\C:\a\..\..\b\node.exe"),
            r"\\?\C:\b\node.exe"
        );
        assert_eq!(
            normpath_expanded(r"\\?\UNC\host\share\a\..\..\node.exe"),
            r"\\?\UNC\host\share\node.exe"
        );

        // Chained shim ending in an interpreter is refused.
        let chain_interp = tempfile::tempdir().unwrap();
        fs::write(chain_interp.path().join("cmd.exe"), b"MZ").unwrap();
        fs::write(chain_interp.path().join("inner.cmd"), "@echo %*\r\n").unwrap();
        fs::write(
            chain_interp.path().join("s2.cmd"),
            "@\"%~dp0cmd.exe\" /c \"%~dp0inner.cmd\" %*\r\n",
        )
        .unwrap();
        let s1 = chain_interp.path().join("s1.cmd");
        fs::write(&s1, "@\"%~dp0s2.cmd\" %*\r\n").unwrap();
        let env = win_env(None, None);
        assert_eq!(cmd_shim_target_with(&s1, &env, None), None);
        assert!(
            launch_argv_with(
                &[s1.to_string_lossy().into_owned(), "a&calc".to_owned()],
                &env,
                None
            )
            .is_err()
        );

        // npm `%_prog%` falls back to `variables["_prog"]` when local node.exe is absent.
        let npm_fb = tempfile::tempdir().unwrap();
        let alt_bin = npm_fb.path().join("runtime");
        fs::create_dir_all(&alt_bin).unwrap();
        let alt_exe = alt_bin.join("runtime.exe");
        fs::write(&alt_exe, b"MZ").unwrap();
        let fb_shim = npm_fb.path().join("tool.cmd");
        fs::write(
            &fb_shim,
            format!(
                "@ECHO off\r\nSET dp0=%~dp0\r\nIF EXIST \"%dp0%\\node.exe\" (\r\n  SET \"_prog=%dp0%\\node.exe\"\r\n) ELSE (\r\n  SET \"_prog={}\"\r\n  SET PATHEXT=%PATHEXT:;.JS;=;%\r\n)\r\nendLocal & goto #_undefined_# 2>NUL || title %COMSPEC% & \"%_prog%\" \"%dp0%\\cli.js\" %*\r\n",
                alt_exe.display()
            ),
        )
        .unwrap();
        assert_eq!(
            cmd_shim_target_with(&fb_shim, &env, None),
            Some(vec![
                alt_exe.to_string_lossy().into_owned(),
                npm_fb.path().join("cli.js").to_string_lossy().into_owned(),
            ])
        );

        // Extensionless explicit target inside a shim is never unwrapped.
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("inner.cmd"), "@echo %*\r\n").unwrap();
        let outer = dir.path().join("outer.cmd");
        fs::write(&outer, "@\"%~dp0inner\" %*\r\n").unwrap();
        assert_eq!(cmd_shim_target_with(&outer, &env, None), None);
        assert!(
            launch_argv_with(
                &[outer.to_string_lossy().into_owned(), "a&calc".to_owned()],
                &env,
                None
            )
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn symlink_aliasing_an_interpreter_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("cmd.exe");
        fs::write(&target, b"MZ").unwrap();
        let alias = dir.path().join("innocent.exe");
        std::os::unix::fs::symlink(&target, &alias).unwrap();
        let env = win_env(None, None);
        assert!(!is_direct_executable_with(&alias, &env, None));
    }

    #[cfg(unix)]
    #[test]
    fn posix_x_ok_and_which_check_execute_bits() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("tool");
        fs::write(&script, "#!/bin/sh\n").unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

        let path_os = OsString::from(dir.path());
        assert!(is_executable_file(&script));
        assert_eq!(resolve_executable_path(&script), Some(script.clone()));
        assert_eq!(which("tool", Some(&path_os)), Some(script.clone()));
        assert_eq!(
            launch_argv(&s(&["tool", "a&b", "%x%"])).unwrap(),
            s(&["tool", "a&b", "%x%"])
        );

        fs::set_permissions(&script, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(!is_executable_file(&script));
        assert_eq!(resolve_executable_path(&script), None);
        assert_eq!(which("tool", Some(&path_os)), None);
    }

    #[cfg(windows)]
    #[test]
    fn windows_live_cmd_shim_unwrap_and_disguised_cmd_exe_copy_refused() {
        let dir = tempfile::tempdir().unwrap();
        let system_root = std::env::var("SystemRoot").unwrap_or_else(|_| r"C:\Windows".to_owned());
        let real_cmd = Path::new(&system_root).join("System32").join("cmd.exe");
        assert!(real_cmd.is_file(), "expected System32\\cmd.exe");

        // 1. Live byte-for-byte copy of cmd.exe renamed to notcmd.exe is refused.
        let disguised = dir.path().join("notcmd.exe");
        fs::copy(&real_cmd, &disguised).unwrap();
        let disguised_shim = dir.path().join("disguised.cmd");
        fs::write(
            &disguised_shim,
            format!("@\"{}\" /c %*\r\n", disguised.display()),
        )
        .unwrap();
        assert_eq!(cmd_shim_target(&disguised_shim), None);
        assert!(
            launch_argv(&[
                disguised_shim.to_string_lossy().into_owned(),
                "a&echo PWNED>pwned.txt".to_owned(),
            ])
            .is_err()
        );

        // 2. Same-sized file with 1 byte modified is accepted as a direct target.
        let mut data = fs::read(&disguised).unwrap();
        let last = data.len() - 1;
        data[last] ^= 0xFF;
        let lookalike = dir.path().join("tool.exe");
        fs::write(&lookalike, &data).unwrap();
        let ok_shim = dir.path().join("ok.cmd");
        fs::write(
            &ok_shim,
            format!("@\"{}\" --flag %*\r\n", lookalike.display()),
        )
        .unwrap();
        assert_eq!(
            cmd_shim_target(&ok_shim),
            Some(vec![
                lookalike.to_string_lossy().into_owned(),
                "--flag".to_owned(),
            ])
        );
        assert_eq!(
            launch_argv(&[ok_shim.to_string_lossy().into_owned(), "a&calc".to_owned(),]).unwrap(),
            vec![
                lookalike.to_string_lossy().into_owned(),
                "--flag".to_owned(),
                "a&calc".to_owned(),
            ]
        );

        // 3. Real cmd.exe forwarding shim: injection payload is refused and
        //    literal arguments still run cleanly through cmd.exe.
        let inner = dir.path().join("inner.cmd");
        fs::write(&inner, "@echo inner %*\r\n").unwrap();
        let outer = dir.path().join("outer.cmd");
        fs::write(
            &outer,
            format!("@\"{}\" /c \"%~dp0inner.cmd\" %*\r\n", real_cmd.display()),
        )
        .unwrap();
        assert_eq!(cmd_shim_target(&outer), None);
        assert!(
            launch_argv(&[
                outer.to_string_lossy().into_owned(),
                r#"a" & echo PWNED > pwned.txt & ""#.to_owned(),
            ])
            .is_err()
        );
        let safe = launch_argv(&[
            outer.to_string_lossy().into_owned(),
            "hello".to_owned(),
            "v1.2".to_owned(),
        ])
        .unwrap();
        let out = std::process::Command::new(&safe[0])
            .args(&safe[1..])
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(out.status.success());
        let words: Vec<&str> = std::str::from_utf8(&out.stdout)
            .unwrap()
            .split_whitespace()
            .collect();
        assert_eq!(words, vec!["inner", "hello", "v1.2"]);
        assert!(!dir.path().join("pwned.txt").exists());

        // 4. Real `which` with explicit PATH excludes implicit cwd hits.
        let empty = dir.path().join("empty");
        fs::create_dir_all(&empty).unwrap();
        assert_eq!(which("outer", Some(empty.as_os_str())), None);
        let found = which("outer", Some(dir.path().as_os_str())).unwrap();
        assert_eq!(found, outer);
    }
}
