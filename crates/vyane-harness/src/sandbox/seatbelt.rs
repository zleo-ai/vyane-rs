//! macOS Seatbelt profile generator and `sandbox-exec` argv builder.
//!
//! The generated SBPL profile starts from `(deny default)`. Reads are allowed
//! everywhere except the sensitive locations under the home directory and any
//! extra paths the caller denies. Writes are allowed only to `/dev/null` in
//! [`WorkspaceMode::ReadOnly`], and additionally to the workspace and named
//! roots in [`WorkspaceMode::WritableWorkspace`]. Network access is denied
//! unless [`NetworkAccess::Loopback`] or [`NetworkAccess::Allowed`] is chosen.
//!
//! Paths never appear in the profile text that [`SeatbeltProfile::command_argv`]
//! passes. The profile refers to them as `(param "NAME")` and the values travel
//! as separate `-D NAME=value` arguments, so a path cannot change the profile
//! grammar. Paths are still validated (no control characters, no `.`/`..`,
//! absolute, resolved, no symlinked roots), and
//! [`SeatbeltProfile::inline_profile`] renders a self-contained copy with every
//! value escaped by [`sbpl_string_literal`].
//!
//! Building a profile does not run `sandbox-exec`.

use std::path::{Path, PathBuf};

use super::{
    NetworkAccess, SandboxPolicyError, WorkspaceMode, check_policy_path_text, overlaps,
    resolve_home, resolve_policy_dir, sensitive_paths_under,
};

/// Absolute path of the Seatbelt launcher. It is never looked up on `PATH`.
pub const SANDBOX_EXEC: &str = "/usr/bin/sandbox-exec";

const WRITABLE_PARAM: &str = "WRITABLE_ROOT_";
const DENIED_PARAM: &str = "DENIED_READ_";

/// Quote `text` as an SBPL string literal.
///
/// Backslash and double quote are escaped. Control characters, including NUL
/// and newline, are refused rather than escaped.
pub fn sbpl_string_literal(text: &str) -> Result<String, SandboxPolicyError> {
    if let Some(bad) = text.chars().find(|c| c.is_control()) {
        return Err(SandboxPolicyError::new(format!(
            "SBPL string contains control character U+{:04X}",
            u32::from(bad)
        )));
    }
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for ch in text.chars() {
        if matches!(ch, '"' | '\\') {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('"');
    Ok(out)
}

/// Seatbelt policy inputs. Call [`SeatbeltPolicy::build`] to validate them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeatbeltPolicy {
    workspace: PathBuf,
    mode: WorkspaceMode,
    writable_roots: Vec<PathBuf>,
    denied_reads: Vec<PathBuf>,
    network: NetworkAccess,
    home: Option<PathBuf>,
}

impl SeatbeltPolicy {
    /// A read-only, network-denied policy for `workspace`.
    ///
    /// The home directory comes from the platform lookup; see
    /// [`SeatbeltPolicy::home_dir`] to set it.
    pub fn new(workspace: impl Into<PathBuf>) -> Self {
        Self {
            workspace: workspace.into(),
            mode: WorkspaceMode::ReadOnly,
            writable_roots: Vec::new(),
            denied_reads: Vec::new(),
            network: NetworkAccess::Denied,
            home: dirs::home_dir(),
        }
    }

    /// Set the workspace mode.
    #[must_use]
    pub fn mode(mut self, mode: WorkspaceMode) -> Self {
        self.mode = mode;
        self
    }

    /// Add a writable directory. Only valid with
    /// [`WorkspaceMode::WritableWorkspace`].
    #[must_use]
    pub fn writable_root(mut self, path: impl Into<PathBuf>) -> Self {
        self.writable_roots.push(path.into());
        self
    }

    /// Deny reads below `path` in addition to the sensitive home locations.
    #[must_use]
    pub fn deny_read(mut self, path: impl Into<PathBuf>) -> Self {
        self.denied_reads.push(path.into());
        self
    }

    /// Set the network access level.
    #[must_use]
    pub fn network(mut self, network: NetworkAccess) -> Self {
        self.network = network;
        self
    }

    /// Use `home` to locate the sensitive directories.
    #[must_use]
    pub fn home_dir(mut self, home: impl Into<PathBuf>) -> Self {
        self.home = Some(home.into());
        self
    }

    /// Validate the inputs and render the profile.
    ///
    /// Fails closed when the home directory is unknown, a path is malformed,
    /// the workspace sits inside a denied location, a writable root overlaps a
    /// denied location or contains the home directory, or writable roots are
    /// named in read-only mode.
    pub fn build(&self) -> Result<SeatbeltProfile, SandboxPolicyError> {
        let workspace = resolve_policy_dir(&self.workspace, "workspace")?;
        let home = self.home.as_deref().ok_or_else(|| {
            SandboxPolicyError::new(
                "home directory is unavailable; sensitive paths cannot be protected",
            )
        })?;
        let home = resolve_home(home)?;

        let mut denied = Vec::new();
        for path in sensitive_paths_under(&home) {
            push_denied(&mut denied, path)?;
        }
        for path in &self.denied_reads {
            check_policy_path_text(path, "denied read path")?;
            if !path.is_absolute() {
                return Err(SandboxPolicyError::new(format!(
                    "denied read path must be absolute: {}",
                    path.display()
                )));
            }
            push_denied(&mut denied, path.clone())?;
        }
        if let Some(hit) = denied.iter().find(|deny| workspace.starts_with(deny)) {
            return Err(SandboxPolicyError::new(format!(
                "workspace {} is inside denied path {}",
                workspace.display(),
                hit.display()
            )));
        }

        let mut writable = Vec::new();
        match self.mode {
            WorkspaceMode::ReadOnly => {
                if !self.writable_roots.is_empty() {
                    return Err(SandboxPolicyError::new(
                        "writable roots were named for a read-only workspace",
                    ));
                }
            }
            WorkspaceMode::WritableWorkspace => {
                writable.push(workspace.clone());
                for raw in &self.writable_roots {
                    let root = resolve_policy_dir(raw, "writable root")?;
                    if !writable.contains(&root) {
                        writable.push(root);
                    }
                }
            }
        }
        for root in &writable {
            if home.starts_with(root) {
                return Err(SandboxPolicyError::new(format!(
                    "writable root {} contains the home directory",
                    root.display()
                )));
            }
            if let Some(hit) = denied.iter().find(|deny| overlaps(root, deny)) {
                return Err(SandboxPolicyError::new(format!(
                    "writable root {} overlaps denied path {}",
                    root.display(),
                    hit.display()
                )));
            }
        }

        let mut params = Vec::new();
        for (index, path) in writable.iter().enumerate() {
            params.push((format!("{WRITABLE_PARAM}{index}"), path_text(path)?));
        }
        for (index, path) in denied.iter().enumerate() {
            params.push((format!("{DENIED_PARAM}{index}"), path_text(path)?));
        }
        let profile = render_profile(writable.len(), denied.len(), self.network);
        Ok(SeatbeltProfile {
            profile,
            params,
            workspace,
            writable_roots: writable,
            denied_reads: denied,
            network: self.network,
        })
    }
}

fn push_denied(denied: &mut Vec<PathBuf>, path: PathBuf) -> Result<(), SandboxPolicyError> {
    // A symlinked credential directory is denied under both names.
    if let Ok(resolved) = std::fs::canonicalize(&path) {
        check_policy_path_text(&resolved, "denied read path")?;
        if resolved != path && !denied.contains(&resolved) {
            denied.push(resolved);
        }
    }
    if !denied.contains(&path) {
        denied.push(path);
    }
    Ok(())
}

fn path_text(path: &Path) -> Result<String, SandboxPolicyError> {
    check_policy_path_text(path, "policy path").map(ToOwned::to_owned)
}

fn param(name: &str) -> String {
    format!("(param \"{name}\")")
}

fn not_denied(denied: usize) -> String {
    (0..denied)
        .map(|index| {
            format!(
                " (require-not (subpath {}))",
                param(&format!("{DENIED_PARAM}{index}"))
            )
        })
        .collect()
}

fn render_profile(writable: usize, denied: usize, network: NetworkAccess) -> String {
    let mut p = String::new();
    p.push_str("(version 1)\n");
    p.push_str("(deny default)\n");
    p.push_str("(allow process-exec)\n");
    p.push_str("(allow process-fork)\n");
    p.push_str("(allow signal (target same-sandbox))\n");
    p.push_str("(allow process-info* (target same-sandbox))\n");
    p.push_str("(allow sysctl-read)\n");
    p.push_str("(allow mach-lookup (global-name \"com.apple.system.opendirectoryd.libinfo\"))\n");
    p.push_str("(allow file-map-executable)\n");
    let exclude = not_denied(denied);
    p.push_str(&format!(
        "(allow file-read* (require-all (subpath \"/\"){exclude}))\n"
    ));
    p.push_str("(allow file-write-data (literal \"/dev/null\"))\n");
    for index in 0..writable {
        p.push_str(&format!(
            "(allow file-write* (require-all (subpath {}){exclude}))\n",
            param(&format!("{WRITABLE_PARAM}{index}"))
        ));
    }
    match network {
        NetworkAccess::Denied => {}
        NetworkAccess::Loopback => {
            p.push_str("(allow network-outbound (remote ip \"localhost:*\"))\n");
            p.push_str("(allow network-inbound (local ip \"localhost:*\"))\n");
            p.push_str("(allow network-bind (local ip \"localhost:*\"))\n");
        }
        NetworkAccess::Allowed => {
            p.push_str("(allow network*)\n");
            p.push_str("(allow system-socket)\n");
            p.push_str("(allow mach-lookup (global-name \"com.apple.dnssd.service\"))\n");
        }
    }
    // Explicit denials repeat the exclusions above so the intent is visible.
    for index in 0..denied {
        let name = param(&format!("{DENIED_PARAM}{index}"));
        p.push_str(&format!("(deny file-read* (subpath {name}))\n"));
        p.push_str(&format!("(deny file-write* (subpath {name}))\n"));
    }
    p
}

/// A validated Seatbelt profile and its parameter values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeatbeltProfile {
    profile: String,
    params: Vec<(String, String)>,
    workspace: PathBuf,
    writable_roots: Vec<PathBuf>,
    denied_reads: Vec<PathBuf>,
    network: NetworkAccess,
}

impl SeatbeltProfile {
    /// The SBPL text. It names paths only through `(param …)`.
    pub fn profile(&self) -> &str {
        &self.profile
    }

    /// `(name, value)` pairs passed as `-D name=value`.
    pub fn params(&self) -> &[(String, String)] {
        &self.params
    }

    /// The resolved workspace.
    pub fn workspace(&self) -> &Path {
        &self.workspace
    }

    /// Resolved writable roots. Empty in read-only mode.
    pub fn writable_roots(&self) -> &[PathBuf] {
        &self.writable_roots
    }

    /// Every path whose reads and writes are denied.
    pub fn denied_reads(&self) -> &[PathBuf] {
        &self.denied_reads
    }

    /// The network access level.
    pub fn network(&self) -> NetworkAccess {
        self.network
    }

    /// The profile with each parameter replaced by an escaped string literal.
    pub fn inline_profile(&self) -> Result<String, SandboxPolicyError> {
        let mut text = self.profile.clone();
        // Longest names first so `…_1` never matches inside `…_10`.
        let mut params: Vec<&(String, String)> = self.params.iter().collect();
        params.sort_by_key(|(name, _)| std::cmp::Reverse(name.len()));
        for (name, value) in params {
            text = text.replace(&param(name), &sbpl_string_literal(value)?);
        }
        Ok(text)
    }

    /// `sandbox-exec -p <profile> -D name=value … -- <command…>`.
    ///
    /// The command must be non-empty and its arguments must not contain NUL.
    pub fn command_argv(
        &self,
        command: &[impl AsRef<str>],
    ) -> Result<Vec<String>, SandboxPolicyError> {
        let Some(program) = command.first() else {
            return Err(SandboxPolicyError::new("sandboxed command is empty"));
        };
        if program.as_ref().is_empty() {
            return Err(SandboxPolicyError::new("sandboxed program is empty"));
        }
        if command.iter().any(|arg| arg.as_ref().contains('\0')) {
            return Err(SandboxPolicyError::new("sandboxed command contains NUL"));
        }
        let mut argv = vec![
            SANDBOX_EXEC.to_string(),
            "-p".to_string(),
            self.profile.clone(),
        ];
        for (name, value) in &self.params {
            argv.push("-D".to_string());
            argv.push(format!("{name}={value}"));
        }
        argv.push("--".to_string());
        argv.extend(command.iter().map(|arg| arg.as_ref().to_string()));
        Ok(argv)
    }
}

#[cfg(all(test, unix))]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::fs;

    use super::*;

    struct Layout {
        _tmp: tempfile::TempDir,
        home: PathBuf,
        work: PathBuf,
        other: PathBuf,
    }

    fn layout() -> Layout {
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let home = root.join("home");
        let work = home.join("project");
        let other = root.join("scratch");
        for dir in [&work, &other, &home.join(".ssh")] {
            fs::create_dir_all(dir).unwrap();
        }
        Layout {
            _tmp: tmp,
            home,
            work,
            other,
        }
    }

    fn value<'a>(profile: &'a SeatbeltProfile, name: &str) -> Option<&'a str> {
        profile
            .params()
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    #[test]
    fn read_only_profile_denies_writes_network_and_sensitive_reads() {
        let l = layout();
        let profile = SeatbeltPolicy::new(&l.work)
            .home_dir(&l.home)
            .build()
            .unwrap();
        let text = profile.profile();
        assert!(text.starts_with("(version 1)\n(deny default)\n"));
        assert!(
            !text.contains("network"),
            "network is denied by default:\n{text}"
        );
        assert!(!text.contains("file-write* (require-all"), "{text}");
        assert!(text.contains("(allow file-write-data (literal \"/dev/null\"))"));
        assert!(profile.writable_roots().is_empty());
        assert_eq!(profile.network(), NetworkAccess::Denied);
        for sensitive in [".ssh", ".aws", ".gnupg", ".kube"] {
            let path = l.home.join(sensitive);
            assert!(profile.denied_reads().contains(&path), "{sensitive}");
        }
        let index = profile
            .denied_reads()
            .iter()
            .position(|p| p == &l.home.join(".ssh"))
            .unwrap();
        let name = format!("{DENIED_PARAM}{index}");
        assert_eq!(
            value(&profile, &name),
            Some(l.home.join(".ssh").to_str().unwrap())
        );
        assert!(text.contains(&format!("(require-not (subpath (param \"{name}\")))")));
        assert!(text.contains(&format!("(deny file-read* (subpath (param \"{name}\")))")));
    }

    #[test]
    fn profile_text_never_contains_a_path() {
        let l = layout();
        let profile = SeatbeltPolicy::new(&l.work)
            .home_dir(&l.home)
            .mode(WorkspaceMode::WritableWorkspace)
            .writable_root(&l.other)
            .build()
            .unwrap();
        let root = l.home.parent().unwrap().to_str().unwrap();
        assert!(!profile.profile().contains(root));
        assert_eq!(value(&profile, "WRITABLE_ROOT_0"), l.work.to_str());
        assert_eq!(value(&profile, "WRITABLE_ROOT_1"), l.other.to_str());
        assert!(
            profile
                .profile()
                .contains("(allow file-write* (require-all (subpath (param \"WRITABLE_ROOT_1\"))")
        );
    }

    #[test]
    fn network_levels_are_explicit() {
        let l = layout();
        let base = SeatbeltPolicy::new(&l.work).home_dir(&l.home);
        let loopback = base
            .clone()
            .network(NetworkAccess::Loopback)
            .build()
            .unwrap();
        assert!(
            loopback
                .profile()
                .contains("(allow network-outbound (remote ip \"localhost:*\"))")
        );
        assert!(!loopback.profile().contains("(allow network*)"));
        let open = base.network(NetworkAccess::Allowed).build().unwrap();
        assert!(open.profile().contains("(allow network*)"));
    }

    #[test]
    fn sbpl_literals_escape_quotes_and_backslashes_and_refuse_control_characters() {
        assert_eq!(sbpl_string_literal("/a/b").unwrap(), "\"/a/b\"");
        assert_eq!(
            sbpl_string_literal("/x\")) (allow default) ((\"").unwrap(),
            "\"/x\\\")) (allow default) ((\\\"\""
        );
        assert_eq!(sbpl_string_literal("/a\\b").unwrap(), "\"/a\\\\b\"");
        for bad in ["/a\nb", "/a\0b", "/a\rb", "/a\u{85}b"] {
            assert!(sbpl_string_literal(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn injection_paths_are_refused_or_stay_inside_one_literal() {
        let l = layout();
        for bad in [
            "/tmp/x\n(allow default)",
            "/tmp/x\0",
            "/tmp/x\r(allow file-write* (subpath \"/\"))",
        ] {
            let err = SeatbeltPolicy::new(&l.work)
                .home_dir(&l.home)
                .deny_read(bad)
                .build()
                .unwrap_err();
            assert!(err.to_string().contains("control character"), "{err}");
        }
        // A quote/paren-laden but otherwise legal directory name is quoted.
        let weird = l.other.join("a\") (allow default) (\"b");
        fs::create_dir(&weird).unwrap();
        let profile = SeatbeltPolicy::new(&l.work)
            .home_dir(&l.home)
            .mode(WorkspaceMode::WritableWorkspace)
            .writable_root(&weird)
            .build()
            .unwrap();
        assert!(!profile.profile().contains("(allow default)"));
        let inline = profile.inline_profile().unwrap();
        assert!(!inline.contains("(param "), "{inline}");
        assert!(
            inline.contains("\\\") (allow default) (\\\"b\""),
            "{inline}"
        );
        assert_eq!(
            inline.matches("(allow default)").count(),
            1,
            "the only occurrence is inside the escaped literal"
        );
    }

    #[test]
    fn traversal_relative_and_symlinked_roots_are_refused() {
        let l = layout();
        let base = || {
            SeatbeltPolicy::new(&l.work)
                .home_dir(&l.home)
                .mode(WorkspaceMode::WritableWorkspace)
        };
        let traversal = l.work.join("..").join("..").join("scratch");
        assert!(base().writable_root(&traversal).build().is_err());
        assert!(base().writable_root("relative/dir").build().is_err());
        assert!(
            SeatbeltPolicy::new(l.work.join(".."))
                .home_dir(&l.home)
                .build()
                .is_err()
        );
        let link = l.other.join("to-ssh");
        std::os::unix::fs::symlink(l.home.join(".ssh"), &link).unwrap();
        let err = base().writable_root(&link).build().unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
        assert!(base().writable_root("/").build().is_err());
    }

    #[test]
    fn writable_roots_must_not_overlap_sensitive_paths_or_contain_home() {
        let l = layout();
        let base = || {
            SeatbeltPolicy::new(&l.work)
                .home_dir(&l.home)
                .mode(WorkspaceMode::WritableWorkspace)
        };
        let err = base()
            .writable_root(l.home.join(".ssh"))
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("overlaps denied"), "{err}");
        let err = base().writable_root(&l.home).build().unwrap_err();
        assert!(err.to_string().contains("home directory"), "{err}");
        // Writing the home directory itself is refused even without a
        // sensitive subdirectory inside it.
        let err = SeatbeltPolicy::new(&l.home)
            .home_dir(l.home.join("nested-home"))
            .mode(WorkspaceMode::WritableWorkspace)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("home directory"), "{err}");
        // A workspace inside a sensitive directory is refused in either mode.
        assert!(
            SeatbeltPolicy::new(l.home.join(".ssh"))
                .home_dir(&l.home)
                .build()
                .is_err()
        );
    }

    #[test]
    fn read_only_mode_refuses_writable_roots_and_missing_home() {
        let l = layout();
        let err = SeatbeltPolicy::new(&l.work)
            .home_dir(&l.home)
            .writable_root(&l.other)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("read-only"), "{err}");
        let mut no_home = SeatbeltPolicy::new(&l.work);
        no_home.home = None;
        assert!(no_home.build().is_err());
    }

    #[test]
    fn symlinked_credential_dirs_are_denied_under_both_names() {
        let l = layout();
        let real = l.other.join("real-aws");
        fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, l.home.join(".aws")).unwrap();
        let profile = SeatbeltPolicy::new(&l.work)
            .home_dir(&l.home)
            .build()
            .unwrap();
        assert!(profile.denied_reads().contains(&real));
        assert!(profile.denied_reads().contains(&l.home.join(".aws")));
        // ... and the real target cannot then be granted as writable.
        let err = SeatbeltPolicy::new(&l.work)
            .home_dir(&l.home)
            .mode(WorkspaceMode::WritableWorkspace)
            .writable_root(&real)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("overlaps denied"), "{err}");
    }

    #[test]
    fn command_argv_uses_the_absolute_launcher_and_separates_the_command() {
        let l = layout();
        let profile = SeatbeltPolicy::new(&l.work)
            .home_dir(&l.home)
            .build()
            .unwrap();
        let argv = profile.command_argv(&["/bin/echo", "hi"]).unwrap();
        assert_eq!(argv[0], SANDBOX_EXEC);
        assert_eq!(argv[1], "-p");
        assert_eq!(argv[2], profile.profile());
        let dash = argv.iter().position(|a| a == "--").unwrap();
        assert_eq!(&argv[dash + 1..], ["/bin/echo", "hi"]);
        assert_eq!((dash - 3) / 2, profile.params().len());
        assert!(argv[3..dash].chunks(2).all(|pair| pair[0] == "-D"));
        assert!(profile.command_argv(&[] as &[&str]).is_err());
        assert!(profile.command_argv(&["/bin/echo", "a\0b"]).is_err());
    }
}
