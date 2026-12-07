//! Linux Landlock ruleset description and fail-closed validator.
//!
//! This module is plain data. It does not call `landlock_create_ruleset` or
//! any other system call, so it compiles and tests on every host. It turns a
//! workspace policy into the access masks and path rules a Landlock enforcer
//! would install, and it refuses layouts Landlock cannot express.
//!
//! Landlock is an allow-list: once an access right is handled, only the path
//! rules grant it, and a grant on a directory covers everything below it. A
//! protected path therefore cannot be carved out of a granted directory. The
//! validator refuses any granted root that contains, equals, or sits inside a
//! protected path instead of producing a ruleset that silently exposes it.
//!
//! Paths are checked as POSIX text: absolute, `/`-separated, free of control
//! characters, `.` and `..` segments, and repeated separators.
#![cfg_attr(
    unix,
    doc = "On Unix hosts [`LandlockPolicy::resolve_on_host`] additionally resolves symlinks and repeats the checks on the resolved paths."
)]
#![cfg_attr(
    not(unix),
    doc = "On Unix hosts, `LandlockPolicy::resolve_on_host` additionally resolves symlinks and repeats the checks on the resolved paths."
)]

use super::{NetworkAccess, SENSITIVE_HOME_SUBPATHS, SandboxPolicyError, WorkspaceMode};

/// `LANDLOCK_ACCESS_FS_*` bits from the kernel UAPI.
pub mod access_fs {
    /// Execute a file.
    pub const EXECUTE: u64 = 1 << 0;
    /// Open a file with write access.
    pub const WRITE_FILE: u64 = 1 << 1;
    /// Open a file with read access.
    pub const READ_FILE: u64 = 1 << 2;
    /// Open a directory or list its content.
    pub const READ_DIR: u64 = 1 << 3;
    /// Remove an empty directory or rename one.
    pub const REMOVE_DIR: u64 = 1 << 4;
    /// Unlink or rename a file.
    pub const REMOVE_FILE: u64 = 1 << 5;
    /// Create a character device.
    pub const MAKE_CHAR: u64 = 1 << 6;
    /// Create or rename a directory.
    pub const MAKE_DIR: u64 = 1 << 7;
    /// Create or rename a regular file.
    pub const MAKE_REG: u64 = 1 << 8;
    /// Create a UNIX domain socket.
    pub const MAKE_SOCK: u64 = 1 << 9;
    /// Create a named pipe.
    pub const MAKE_FIFO: u64 = 1 << 10;
    /// Create a block device.
    pub const MAKE_BLOCK: u64 = 1 << 11;
    /// Create a symbolic link.
    pub const MAKE_SYM: u64 = 1 << 12;
    /// Link or rename a file across directories (ABI 2).
    pub const REFER: u64 = 1 << 13;
    /// Truncate a file (ABI 3).
    pub const TRUNCATE: u64 = 1 << 14;
    /// `ioctl` on a device file (ABI 5).
    pub const IOCTL_DEV: u64 = 1 << 15;
}

/// `LANDLOCK_ACCESS_NET_*` bits (ABI 4).
pub mod access_net {
    /// Bind a TCP socket to a port.
    pub const BIND_TCP: u64 = 1 << 0;
    /// Connect a TCP socket to a port.
    pub const CONNECT_TCP: u64 = 1 << 1;
}

/// `LANDLOCK_SCOPE_*` bits (ABI 6).
pub mod scope {
    /// Abstract UNIX sockets outside the domain.
    pub const ABSTRACT_UNIX_SOCKET: u64 = 1 << 0;
    /// Signals to processes outside the domain.
    pub const SIGNAL: u64 = 1 << 1;
}

/// Highest ABI version whose rights this module knows. A newer kernel ABI is
/// treated as this one: rights added later are not handled.
pub const LANDLOCK_SUPPORTED_ABI: u32 = 6;

/// Common read-only system roots for running ordinary binaries.
pub const LANDLOCK_SYSTEM_READ_ROOTS: &[&str] =
    &["/usr", "/bin", "/sbin", "/lib", "/lib64", "/etc"];

/// Rights granted on read-only roots.
pub const READ_ACCESS: u64 = access_fs::EXECUTE | access_fs::READ_FILE | access_fs::READ_DIR;

/// Rights granted on writable roots before masking by ABI. Device creation
/// and device `ioctl` are never granted.
pub const WRITE_ACCESS: u64 = READ_ACCESS
    | access_fs::WRITE_FILE
    | access_fs::REMOVE_DIR
    | access_fs::REMOVE_FILE
    | access_fs::MAKE_DIR
    | access_fs::MAKE_REG
    | access_fs::MAKE_SOCK
    | access_fs::MAKE_FIFO
    | access_fs::MAKE_SYM
    | access_fs::REFER
    | access_fs::TRUNCATE;

/// Filesystem rights the given ABI can handle.
pub fn handled_access_fs(abi: u32) -> u64 {
    let mut mask = (1 << 13) - 1;
    if abi >= 2 {
        mask |= access_fs::REFER;
    }
    if abi >= 3 {
        mask |= access_fs::TRUNCATE;
    }
    if abi >= 5 {
        mask |= access_fs::IOCTL_DEV;
    }
    mask
}

/// One path rule: `allowed_access` below `path`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandlockPathRule {
    /// Normalized absolute POSIX path.
    pub path: String,
    /// `access_fs` bits, already masked by the handled set.
    pub allowed_access: u64,
}

/// A validated Landlock ruleset description.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandlockRuleset {
    /// ABI version the masks were computed for.
    pub abi: u32,
    /// `handled_access_fs` for `landlock_create_ruleset`.
    pub handled_access_fs: u64,
    /// `handled_access_net`; non-zero means no TCP bind/connect is allowed.
    pub handled_access_net: u64,
    /// `scoped` bits (ABI 6).
    pub scoped: u64,
    /// Path-beneath rules, in first-seen order.
    pub rules: Vec<LandlockPathRule>,
    /// Paths no rule reaches.
    pub protected: Vec<String>,
}

impl LandlockRuleset {
    /// Access the rules grant at `path` (the union of every covering rule).
    pub fn access_at(&self, path: &str) -> u64 {
        self.rules
            .iter()
            .filter(|rule| within(path, &rule.path))
            .fold(0, |acc, rule| acc | rule.allowed_access)
    }
}

/// Landlock policy inputs. Call [`LandlockPolicy::build`] to validate them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandlockPolicy {
    abi: u32,
    workspace: String,
    mode: WorkspaceMode,
    read_roots: Vec<String>,
    writable_roots: Vec<String>,
    protected: Vec<String>,
    home: Option<String>,
    network: NetworkAccess,
}

impl LandlockPolicy {
    /// A read-only, network-denied policy for `workspace` at kernel ABI `abi`.
    ///
    /// The home directory comes from the platform lookup; see
    /// [`LandlockPolicy::home_dir`] to set it.
    pub fn new(workspace: impl Into<String>, abi: u32) -> Self {
        Self {
            abi,
            workspace: workspace.into(),
            mode: WorkspaceMode::ReadOnly,
            read_roots: Vec::new(),
            writable_roots: Vec::new(),
            protected: Vec::new(),
            home: dirs::home_dir().and_then(|home| home.to_str().map(ToOwned::to_owned)),
            network: NetworkAccess::Denied,
        }
    }

    /// Set the workspace mode.
    #[must_use]
    pub fn mode(mut self, mode: WorkspaceMode) -> Self {
        self.mode = mode;
        self
    }

    /// Add a read-only root.
    #[must_use]
    pub fn read_root(mut self, path: impl Into<String>) -> Self {
        self.read_roots.push(path.into());
        self
    }

    /// Add [`LANDLOCK_SYSTEM_READ_ROOTS`].
    #[must_use]
    pub fn system_read_roots(mut self) -> Self {
        self.read_roots
            .extend(LANDLOCK_SYSTEM_READ_ROOTS.iter().map(|s| (*s).to_string()));
        self
    }

    /// Add a writable root. Only valid with
    /// [`WorkspaceMode::WritableWorkspace`].
    #[must_use]
    pub fn writable_root(mut self, path: impl Into<String>) -> Self {
        self.writable_roots.push(path.into());
        self
    }

    /// Protect `path` in addition to the sensitive home locations.
    #[must_use]
    pub fn protect(mut self, path: impl Into<String>) -> Self {
        self.protected.push(path.into());
        self
    }

    /// Use `home` to locate the sensitive directories.
    #[must_use]
    pub fn home_dir(mut self, home: impl Into<String>) -> Self {
        self.home = Some(home.into());
        self
    }

    /// Set the network access level.
    ///
    /// Landlock network rules are port based, so [`NetworkAccess::Loopback`]
    /// cannot be expressed and is refused by [`LandlockPolicy::build`].
    #[must_use]
    pub fn network(mut self, network: NetworkAccess) -> Self {
        self.network = network;
        self
    }

    /// Validate the policy lexically and compute the ruleset.
    pub fn build(&self) -> Result<LandlockRuleset, SandboxPolicyError> {
        if self.abi == 0 {
            return Err(SandboxPolicyError::new(
                "Landlock ABI 0: Landlock is unavailable on this kernel",
            ));
        }
        let abi = self.abi.min(LANDLOCK_SUPPORTED_ABI);
        let handled_fs = handled_access_fs(abi);
        let handled_net = match self.network {
            NetworkAccess::Allowed => 0,
            NetworkAccess::Loopback => {
                return Err(SandboxPolicyError::new(
                    "Landlock cannot restrict network access to loopback; it only filters TCP ports",
                ));
            }
            NetworkAccess::Denied if abi < 4 => {
                return Err(SandboxPolicyError::new(format!(
                    "Landlock ABI {abi} cannot deny network access (ABI 4 is required)"
                )));
            }
            NetworkAccess::Denied => access_net::BIND_TCP | access_net::CONNECT_TCP,
        };
        let scoped = if abi >= 6 {
            scope::ABSTRACT_UNIX_SOCKET | scope::SIGNAL
        } else {
            0
        };

        let workspace = normalize_posix(&self.workspace, "workspace")?;
        if workspace == "/" {
            return Err(SandboxPolicyError::new("workspace is the filesystem root"));
        }
        let home = self.home.as_deref().ok_or_else(|| {
            SandboxPolicyError::new(
                "home directory is unavailable; sensitive paths cannot be protected",
            )
        })?;
        let home = normalize_posix(home, "home directory")?;
        let mut protected = Vec::new();
        for path in sensitive_under(&home) {
            push_unique(&mut protected, normalize_posix(&path, "protected path")?);
        }
        for raw in &self.protected {
            push_unique(&mut protected, normalize_posix(raw, "protected path")?);
        }

        let mut rules: Vec<LandlockPathRule> = Vec::new();
        let mut grant = |path: String, access: u64| {
            let access = access & handled_fs;
            match rules.iter_mut().find(|rule| rule.path == path) {
                Some(rule) => rule.allowed_access |= access,
                None => rules.push(LandlockPathRule {
                    path,
                    allowed_access: access,
                }),
            }
        };
        for raw in &self.read_roots {
            grant(normalize_posix(raw, "read root")?, READ_ACCESS);
        }
        match self.mode {
            WorkspaceMode::ReadOnly => {
                if !self.writable_roots.is_empty() {
                    return Err(SandboxPolicyError::new(
                        "writable roots were named for a read-only workspace",
                    ));
                }
                grant(workspace.clone(), READ_ACCESS);
            }
            WorkspaceMode::WritableWorkspace => {
                grant(workspace.clone(), WRITE_ACCESS);
                for raw in &self.writable_roots {
                    let root = normalize_posix(raw, "writable root")?;
                    if root == "/" {
                        return Err(SandboxPolicyError::new(
                            "writable root is the filesystem root",
                        ));
                    }
                    if within(&home, &root) {
                        return Err(SandboxPolicyError::new(format!(
                            "writable root {root} contains the home directory"
                        )));
                    }
                    grant(root, WRITE_ACCESS);
                }
            }
        }

        let ruleset = LandlockRuleset {
            abi,
            handled_access_fs: handled_fs,
            handled_access_net: handled_net,
            scoped,
            rules,
            protected,
        };
        check_protected(&ruleset)?;
        Ok(ruleset)
    }

    /// Resolve every path on this host, then [`LandlockPolicy::build`].
    ///
    /// The workspace and writable roots must exist, be directories, and not
    /// be symlinks themselves. Missing read roots are dropped; existing ones
    /// are replaced by their resolved path. A protected path that exists is
    /// protected under both its given and its resolved name, so a symlink
    /// cannot route a granted root into it.
    #[cfg(unix)]
    pub fn resolve_on_host(&self) -> Result<LandlockRuleset, SandboxPolicyError> {
        use std::path::Path;

        let strict = |raw: &str, what: &str| -> Result<String, SandboxPolicyError> {
            let text = normalize_posix(raw, what)?;
            let resolved = super::resolve_policy_dir(Path::new(&text), what)?;
            normalize_posix(&resolved.to_string_lossy(), what)
        };
        let mut resolved = self.clone();
        resolved.workspace = strict(&self.workspace, "workspace")?;
        resolved.writable_roots = self
            .writable_roots
            .iter()
            .map(|raw| strict(raw, "writable root"))
            .collect::<Result<_, _>>()?;
        resolved.read_roots = Vec::new();
        for raw in &self.read_roots {
            let text = normalize_posix(raw, "read root")?;
            if let Ok(real) = std::fs::canonicalize(&text) {
                push_unique(
                    &mut resolved.read_roots,
                    normalize_posix(&real.to_string_lossy(), "read root")?,
                );
            }
        }
        if let Some(home) = &self.home {
            let home = normalize_posix(home, "home directory")?;
            let mut extra = Vec::new();
            for path in sensitive_under(&home)
                .into_iter()
                .chain(self.protected.iter().cloned())
            {
                if let Ok(real) = std::fs::canonicalize(&path) {
                    extra.push(normalize_posix(&real.to_string_lossy(), "protected path")?);
                }
            }
            if let Ok(real) = std::fs::canonicalize(&home) {
                resolved.home = Some(normalize_posix(&real.to_string_lossy(), "home directory")?);
                // Keep the given spelling protected as well.
                for path in sensitive_under(&home) {
                    extra.push(normalize_posix(&path, "protected path")?);
                }
            }
            for path in extra {
                push_unique(&mut resolved.protected, path);
            }
        }
        resolved.build()
    }
}

fn check_protected(ruleset: &LandlockRuleset) -> Result<(), SandboxPolicyError> {
    for protected in &ruleset.protected {
        for rule in &ruleset.rules {
            if within(protected, &rule.path) {
                return Err(SandboxPolicyError::new(format!(
                    "protected path {protected} lies under granted root {}; Landlock cannot deny access below a granted directory",
                    rule.path
                )));
            }
            if within(&rule.path, protected) {
                return Err(SandboxPolicyError::new(format!(
                    "granted root {} lies inside protected path {protected}",
                    rule.path
                )));
            }
        }
    }
    Ok(())
}

/// [`SENSITIVE_HOME_SUBPATHS`] joined onto a normalized POSIX `home`.
fn sensitive_under(home: &str) -> Vec<String> {
    let base = home.trim_end_matches('/');
    SENSITIVE_HOME_SUBPATHS
        .iter()
        .map(|rel| format!("{base}/{rel}"))
        .collect()
}

fn push_unique(list: &mut Vec<String>, item: String) {
    if !list.contains(&item) {
        list.push(item);
    }
}

/// True when `path` equals `root` or lies below it (POSIX text comparison).
fn within(path: &str, root: &str) -> bool {
    root == "/"
        || path == root
        || path
            .strip_prefix(root)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Normalize `raw` as an absolute POSIX path, refusing anything ambiguous.
///
/// A single trailing `/` is removed. Control characters, relative paths,
/// `.` and `..` segments, and repeated separators are refused.
pub fn normalize_posix(raw: &str, what: &str) -> Result<String, SandboxPolicyError> {
    if raw.is_empty() {
        return Err(SandboxPolicyError::new(format!("{what} is empty")));
    }
    if let Some(bad) = raw.chars().find(|c| c.is_control()) {
        return Err(SandboxPolicyError::new(format!(
            "{what} contains control character U+{:04X}: {raw:?}",
            u32::from(bad)
        )));
    }
    let Some(rest) = raw.strip_prefix('/') else {
        return Err(SandboxPolicyError::new(format!(
            "{what} must be an absolute POSIX path: {raw:?}"
        )));
    };
    if rest.is_empty() {
        return Ok("/".to_string());
    }
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    for segment in rest.split('/') {
        match segment {
            "" => {
                return Err(SandboxPolicyError::new(format!(
                    "{what} is not normalized (repeated separator): {raw:?}"
                )));
            }
            "." | ".." => {
                return Err(SandboxPolicyError::new(format!(
                    "{what} is not normalized ({segment:?} segment): {raw:?}"
                )));
            }
            _ => {}
        }
    }
    Ok(format!("/{rest}"))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const HOME: &str = "/home/alice";

    fn policy(workspace: &str) -> LandlockPolicy {
        LandlockPolicy::new(workspace, 4).home_dir(HOME)
    }

    #[test]
    fn handled_masks_follow_the_abi() {
        assert_eq!(handled_access_fs(1), 0x1fff);
        assert_eq!(handled_access_fs(2), 0x3fff);
        assert_eq!(handled_access_fs(3), 0x7fff);
        assert_eq!(handled_access_fs(4), 0x7fff);
        assert_eq!(handled_access_fs(5), 0xffff);
        assert_eq!(WRITE_ACCESS & access_fs::MAKE_CHAR, 0);
        assert_eq!(WRITE_ACCESS & access_fs::MAKE_BLOCK, 0);
        assert_eq!(WRITE_ACCESS & access_fs::IOCTL_DEV, 0);
    }

    #[test]
    fn read_only_ruleset_grants_no_write_and_denies_network() {
        let ruleset = policy("/srv/work").system_read_roots().build().unwrap();
        assert_eq!(ruleset.abi, 4);
        assert_eq!(
            ruleset.handled_access_net,
            access_net::BIND_TCP | access_net::CONNECT_TCP
        );
        assert_eq!(ruleset.scoped, 0);
        let write_bits = WRITE_ACCESS & !READ_ACCESS;
        for rule in &ruleset.rules {
            assert_eq!(rule.allowed_access & write_bits, 0, "{}", rule.path);
        }
        assert_eq!(ruleset.access_at("/srv/work/src/main.rs"), READ_ACCESS);
        assert_eq!(ruleset.access_at("/usr/bin/env"), READ_ACCESS);
        assert_eq!(ruleset.access_at("/var/lib/secret"), 0);
        assert_eq!(ruleset.access_at("/home/alice/.ssh/id_ed25519"), 0);
        assert!(ruleset.protected.contains(&"/home/alice/.aws".to_string()));
    }

    #[test]
    fn writable_ruleset_grants_write_only_to_named_roots() {
        let ruleset = policy("/srv/work")
            .mode(WorkspaceMode::WritableWorkspace)
            .writable_root("/var/tmp/job")
            .build()
            .unwrap();
        let expected = WRITE_ACCESS & handled_access_fs(4);
        assert_eq!(ruleset.access_at("/srv/work/a"), expected);
        assert_eq!(ruleset.access_at("/var/tmp/job/x"), expected);
        assert_eq!(ruleset.access_at("/var/tmp/other"), 0);
        assert_eq!(
            ruleset.access_at("/srv/workshop"),
            0,
            "prefix is not a parent"
        );
    }

    #[test]
    fn network_levels_are_fail_closed() {
        let err = LandlockPolicy::new("/srv/work", 3)
            .home_dir(HOME)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("ABI 4"), "{err}");
        let err = policy("/srv/work")
            .network(NetworkAccess::Loopback)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("loopback"), "{err}");
        let open = LandlockPolicy::new("/srv/work", 1)
            .home_dir(HOME)
            .network(NetworkAccess::Allowed)
            .build()
            .unwrap();
        assert_eq!(open.handled_access_net, 0);
        assert!(
            LandlockPolicy::new("/srv/work", 0)
                .home_dir(HOME)
                .build()
                .is_err()
        );
        let newest = LandlockPolicy::new("/srv/work", 99)
            .home_dir(HOME)
            .build()
            .unwrap();
        assert_eq!(newest.abi, LANDLOCK_SUPPORTED_ABI);
        assert_eq!(newest.scoped, scope::ABSTRACT_UNIX_SOCKET | scope::SIGNAL);
    }

    #[test]
    fn protected_paths_cannot_be_carved_out_of_granted_roots() {
        for (builder, needle) in [
            (policy("/home/alice"), "lies under granted root"),
            (
                policy("/srv/work").read_root("/home"),
                "lies under granted root",
            ),
            (
                policy("/srv/work").read_root("/"),
                "lies under granted root",
            ),
            (policy("/home/alice/.ssh/keys"), "inside protected path"),
            (
                policy("/srv/work").protect("/srv/work/.git"),
                "lies under granted root",
            ),
        ] {
            let err = builder.build().unwrap_err();
            assert!(err.to_string().contains(needle), "{err}");
        }
        let err = policy("/srv/work")
            .mode(WorkspaceMode::WritableWorkspace)
            .writable_root("/home")
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("home directory"), "{err}");
    }

    #[test]
    fn malformed_paths_are_refused() {
        for bad in [
            "",
            "srv/work",
            "./srv",
            "/srv/../etc",
            "/srv/./work",
            "/srv//work",
            "/srv/work\n",
            "/srv/wo\0rk",
            "/srv/\u{1b}work",
        ] {
            assert!(policy(bad).build().is_err(), "{bad:?}");
            assert!(
                policy("/srv/work").read_root(bad).build().is_err(),
                "{bad:?}"
            );
        }
        assert!(policy("/").build().is_err());
        assert_eq!(normalize_posix("/srv/work/", "p").unwrap(), "/srv/work");
        assert_eq!(normalize_posix("/srv/..work", "p").unwrap(), "/srv/..work");
    }

    #[test]
    fn mode_and_home_requirements_fail_closed() {
        let err = policy("/srv/work")
            .writable_root("/var/tmp/job")
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("read-only"), "{err}");
        let mut no_home = LandlockPolicy::new("/srv/work", 4);
        no_home.home = None;
        assert!(no_home.build().is_err());
        let err = policy("/srv/work")
            .mode(WorkspaceMode::WritableWorkspace)
            .writable_root("/")
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("filesystem root"), "{err}");
    }

    #[test]
    fn duplicate_roots_merge_into_one_rule() {
        let ruleset = policy("/srv/work")
            .mode(WorkspaceMode::WritableWorkspace)
            .read_root("/srv/work")
            .read_root("/usr/")
            .read_root("/usr")
            .build()
            .unwrap();
        assert_eq!(ruleset.rules.len(), 2);
        assert_eq!(
            ruleset.rules[0],
            LandlockPathRule {
                path: "/srv/work".to_string(),
                allowed_access: WRITE_ACCESS & handled_access_fs(4),
            }
        );
    }

    #[cfg(unix)]
    #[test]
    fn host_resolution_refuses_symlinked_roots_and_follows_links_into_secrets() {
        use std::fs;
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let home = root.join("home");
        let work = root.join("work");
        let secrets = root.join("secrets");
        for dir in [&home, &work, &secrets] {
            fs::create_dir_all(dir).unwrap();
        }
        let text = |p: &std::path::Path| p.to_str().unwrap().to_string();
        std::os::unix::fs::symlink(&secrets, home.join(".ssh")).unwrap();
        let link = root.join("work-link");
        std::os::unix::fs::symlink(&work, &link).unwrap();

        let base = LandlockPolicy::new(text(&work), 4).home_dir(text(&home));
        let ruleset = base.clone().resolve_on_host().unwrap();
        assert!(ruleset.protected.contains(&text(&secrets)));
        assert!(ruleset.protected.contains(&text(&home.join(".ssh"))));

        let err = LandlockPolicy::new(text(&link), 4)
            .home_dir(text(&home))
            .resolve_on_host()
            .unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");

        // A read root that is a link to the credential target is caught after
        // resolution even though its own name looks harmless.
        let alias = root.join("innocent");
        std::os::unix::fs::symlink(&secrets, &alias).unwrap();
        let err = base
            .clone()
            .read_root(text(&alias))
            .resolve_on_host()
            .unwrap_err();
        assert!(err.to_string().contains("protected"), "{err}");

        // Missing read roots are dropped rather than granted.
        let ruleset = base
            .read_root(text(&root.join("absent")))
            .resolve_on_host()
            .unwrap();
        assert_eq!(ruleset.rules.len(), 1);
    }
}
