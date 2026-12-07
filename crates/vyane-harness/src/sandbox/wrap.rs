//! Opt-in subprocess wrapping with an OS sandbox policy.
//!
//! [`prepare_sandboxed_command`] turns a `program` + `args` pair into the
//! argv that should actually be spawned. It is a pure argv transform: it does
//! not start a process and does not touch the child environment.
//!
//! - [`SandboxWrapConfig::disabled`] (the default) returns the command
//!   unchanged. Existing callers see no difference.
//! - [`SandboxPolicy::Seatbelt`] on macOS validates the policy, renders the
//!   SBPL profile, and wraps the command as
//!   `/usr/bin/sandbox-exec -p <profile> -D … -- <program> <args…>`. The
//!   program and its arguments stay separate argv entries; nothing is joined
//!   into a shell string.
//! - [`SandboxPolicy::Seatbelt`] on any other host fails with
//!   [`SandboxError::UnsupportedBackend`].
//! - [`SandboxPolicy::Landlock`] fails with
//!   [`SandboxError::UnsupportedBackend`] on every host. On Linux the policy is
//!   validated against the host first, so a malformed policy is still reported
//!   as [`SandboxError::InvalidPolicy`]. Landlock enforcement needs system
//!   calls in the child before `exec`, which this crate does not make yet.
//!
//! An enabled configuration never falls back to running the command
//! unconfined. A Windows Job Object is process-tree lifecycle containment and
//! is not offered here as a substitute for filesystem or network isolation.
//!
//! Errors name the backend, the host, and which argument was rejected by
//! position. They never echo argument text or environment values.
//!
//! [`crate::CommandSpec`] applies this transform when a subprocess is spawned.

use std::fmt;

use super::landlock::LandlockPolicy;
use super::seatbelt::SeatbeltPolicy;
use super::{HostOs, SandboxBackend, SandboxPolicyError};

/// The OS sandbox policy to apply when wrapping is enabled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SandboxPolicy {
    /// macOS Seatbelt through `sandbox-exec`.
    Seatbelt(SeatbeltPolicy),
    /// Linux Landlock. Validated, but not enforced yet; see the module docs.
    Landlock(LandlockPolicy),
}

impl SandboxPolicy {
    /// The backend this policy needs.
    pub fn backend(&self) -> SandboxBackend {
        match self {
            Self::Seatbelt(_) => SandboxBackend::Seatbelt,
            Self::Landlock(_) => SandboxBackend::Landlock,
        }
    }
}

impl From<SeatbeltPolicy> for SandboxPolicy {
    fn from(policy: SeatbeltPolicy) -> Self {
        Self::Seatbelt(policy)
    }
}

impl From<LandlockPolicy> for SandboxPolicy {
    fn from(policy: LandlockPolicy) -> Self {
        Self::Landlock(policy)
    }
}

/// Whether, and with which policy, a subprocess is wrapped in a sandbox.
///
/// The default is disabled.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SandboxWrapConfig {
    policy: Option<SandboxPolicy>,
}

impl SandboxWrapConfig {
    /// No sandbox. Commands pass through unchanged.
    pub fn disabled() -> Self {
        Self { policy: None }
    }

    /// Wrap every command with `policy`. Failure to apply it is an error.
    pub fn enabled(policy: impl Into<SandboxPolicy>) -> Self {
        Self {
            policy: Some(policy.into()),
        }
    }

    /// True when a policy is set.
    pub fn is_enabled(&self) -> bool {
        self.policy.is_some()
    }

    /// The policy, when enabled.
    pub fn policy(&self) -> Option<&SandboxPolicy> {
        self.policy.as_ref()
    }
}

/// A sandboxed command cannot be prepared. The caller must not spawn the
/// original command instead.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SandboxError {
    /// The policy failed validation.
    #[error("sandbox policy is invalid: {0}")]
    InvalidPolicy(#[from] SandboxPolicyError),
    /// The command itself cannot be passed through a sandbox launcher.
    #[error("sandboxed command is invalid: {0}")]
    InvalidCommand(CommandProblem),
    /// This host or this build cannot enforce the requested backend.
    #[error("{backend} sandbox is not supported on {host}: {reason}")]
    UnsupportedBackend {
        /// The backend that was requested.
        backend: SandboxBackend,
        /// The host family this binary runs on.
        host: HostName,
        /// Why it cannot be enforced.
        reason: &'static str,
    },
    /// The backend is supported on this host family, but its launcher is
    /// missing on this machine.
    #[error("{backend} sandbox launcher {launcher} is not an executable file")]
    BackendUnavailable {
        /// The backend that was requested.
        backend: SandboxBackend,
        /// The fixed launcher path that was checked.
        launcher: &'static str,
    },
}

/// What is wrong with a command handed to [`prepare_sandboxed_command`].
///
/// Positions are reported instead of text so arguments are never echoed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandProblem {
    /// The program is the empty string.
    EmptyProgram,
    /// The program contains a NUL byte.
    NulInProgram,
    /// The argument at this zero-based index contains a NUL byte.
    NulInArgument(usize),
}

impl fmt::Display for CommandProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyProgram => f.write_str("program is empty"),
            Self::NulInProgram => f.write_str("program contains NUL"),
            Self::NulInArgument(index) => write!(f, "argument {index} contains NUL"),
        }
    }
}

/// A printable host family, used in [`SandboxError::UnsupportedBackend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostName(pub HostOs);

impl fmt::Display for HostName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.0 {
            HostOs::Linux => "linux",
            HostOs::MacOs => "macos",
            HostOs::Windows => "windows",
            HostOs::Other => "this platform",
        })
    }
}

/// The argv to spawn, and the backend confining it (if any).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxedCommand {
    program: String,
    args: Vec<String>,
    backend: Option<SandboxBackend>,
}

impl SandboxedCommand {
    /// The executable to spawn. With Seatbelt this is `sandbox-exec`.
    pub fn program(&self) -> &str {
        &self.program
    }

    /// Arguments after the program.
    pub fn args(&self) -> &[String] {
        &self.args
    }

    /// The enforcing backend, or `None` for a pass-through command.
    pub fn backend(&self) -> Option<SandboxBackend> {
        self.backend
    }

    /// True when a sandbox launcher wraps the command.
    pub fn is_sandboxed(&self) -> bool {
        self.backend.is_some()
    }

    /// Program followed by arguments.
    pub fn argv(&self) -> Vec<String> {
        std::iter::once(self.program.clone())
            .chain(self.args.iter().cloned())
            .collect()
    }

    /// A [`std::process::Command`] for this argv. No environment, working
    /// directory, or stdio is set; the caller applies its own.
    pub fn to_std_command(&self) -> std::process::Command {
        let mut command = std::process::Command::new(&self.program);
        command.args(&self.args);
        command
    }

    fn passthrough(program: &str, args: &[String]) -> Self {
        Self {
            program: program.to_string(),
            args: args.to_vec(),
            backend: None,
        }
    }
}

/// Prepare `program` + `args` for spawning under `config`.
///
/// Disabled: returns the command unchanged and performs no checks.
/// Enabled: validates the command and policy and returns the wrapped argv,
/// or an error. It never returns an unwrapped command when enabled.
pub fn prepare_sandboxed_command(
    program: &str,
    args: &[String],
    config: &SandboxWrapConfig,
) -> Result<SandboxedCommand, SandboxError> {
    let Some(policy) = config.policy() else {
        return Ok(SandboxedCommand::passthrough(program, args));
    };
    check_command(program, args)?;
    prepare_for_host(HostOs::current(), program, args, policy)
}

fn check_command(program: &str, args: &[String]) -> Result<(), SandboxError> {
    if program.is_empty() {
        return Err(SandboxError::InvalidCommand(CommandProblem::EmptyProgram));
    }
    if program.contains('\0') {
        return Err(SandboxError::InvalidCommand(CommandProblem::NulInProgram));
    }
    if let Some(index) = args.iter().position(|arg| arg.contains('\0')) {
        return Err(SandboxError::InvalidCommand(CommandProblem::NulInArgument(
            index,
        )));
    }
    Ok(())
}

fn unsupported(backend: SandboxBackend, host: HostOs, reason: &'static str) -> SandboxError {
    SandboxError::UnsupportedBackend {
        backend,
        host: HostName(host),
        reason,
    }
}

const SEATBELT_OFF_MACOS: &str = "Seatbelt and sandbox-exec exist only on macOS";
const LANDLOCK_NOT_WIRED: &str =
    "Landlock enforcement is not wired into the spawn path; refusing to run unconfined";
const LANDLOCK_OFF_LINUX: &str = "Landlock is a Linux kernel feature";

fn prepare_for_host(
    host: HostOs,
    program: &str,
    args: &[String],
    policy: &SandboxPolicy,
) -> Result<SandboxedCommand, SandboxError> {
    match policy {
        SandboxPolicy::Seatbelt(seatbelt) => {
            if host != HostOs::MacOs {
                return Err(unsupported(
                    SandboxBackend::Seatbelt,
                    host,
                    SEATBELT_OFF_MACOS,
                ));
            }
            wrap_seatbelt(program, args, seatbelt)
        }
        SandboxPolicy::Landlock(landlock) => {
            if host != HostOs::Linux {
                return Err(unsupported(
                    SandboxBackend::Landlock,
                    host,
                    LANDLOCK_OFF_LINUX,
                ));
            }
            validate_landlock(landlock)?;
            Err(unsupported(
                SandboxBackend::Landlock,
                host,
                LANDLOCK_NOT_WIRED,
            ))
        }
    }
}

#[cfg(target_os = "macos")]
fn wrap_seatbelt(
    program: &str,
    args: &[String],
    policy: &SeatbeltPolicy,
) -> Result<SandboxedCommand, SandboxError> {
    use super::seatbelt::SANDBOX_EXEC;

    let profile = policy.build()?;
    if !super::is_executable_file(std::path::Path::new(SANDBOX_EXEC)) {
        return Err(SandboxError::BackendUnavailable {
            backend: SandboxBackend::Seatbelt,
            launcher: SANDBOX_EXEC,
        });
    }
    let command: Vec<&str> = std::iter::once(program)
        .chain(args.iter().map(String::as_str))
        .collect();
    let mut argv = profile.command_argv(&command)?.into_iter();
    let launcher = argv
        .next()
        .ok_or_else(|| SandboxPolicyError::new("sandbox-exec argv is empty"))?;
    Ok(SandboxedCommand {
        program: launcher,
        args: argv.collect(),
        backend: Some(SandboxBackend::Seatbelt),
    })
}

#[cfg(not(target_os = "macos"))]
fn wrap_seatbelt(
    _program: &str,
    _args: &[String],
    _policy: &SeatbeltPolicy,
) -> Result<SandboxedCommand, SandboxError> {
    Err(unsupported(
        SandboxBackend::Seatbelt,
        HostOs::current(),
        SEATBELT_OFF_MACOS,
    ))
}

#[cfg(unix)]
fn validate_landlock(policy: &LandlockPolicy) -> Result<(), SandboxError> {
    policy.resolve_on_host()?;
    Ok(())
}

#[cfg(not(unix))]
fn validate_landlock(policy: &LandlockPolicy) -> Result<(), SandboxError> {
    policy.build()?;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::sandbox::NetworkAccess;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| (*s).to_string()).collect()
    }

    fn seatbelt_config() -> SandboxWrapConfig {
        SandboxWrapConfig::enabled(SeatbeltPolicy::new("/nonexistent/workspace"))
    }

    fn landlock_config() -> SandboxWrapConfig {
        SandboxWrapConfig::enabled(
            LandlockPolicy::new("/nonexistent/workspace", 6).home_dir("/nonexistent/home"),
        )
    }

    #[test]
    fn default_config_is_disabled() {
        let config = SandboxWrapConfig::default();
        assert!(!config.is_enabled());
        assert!(config.policy().is_none());
        assert_eq!(config, SandboxWrapConfig::disabled());
    }

    #[test]
    fn disabled_config_passes_the_command_through_unchanged() {
        let argv = args(&["--flag", "value with spaces", "a;b", "$(x)"]);
        let out = prepare_sandboxed_command("tool", &argv, &SandboxWrapConfig::disabled()).unwrap();
        assert_eq!(out.program(), "tool");
        assert_eq!(out.args(), argv.as_slice());
        assert!(!out.is_sandboxed());
        assert_eq!(out.backend(), None);
        assert_eq!(out.argv()[0], "tool");
        assert_eq!(out.argv().len(), argv.len() + 1);
    }

    #[test]
    fn disabled_config_performs_no_validation() {
        // Pass-through must not change behavior, even for odd input.
        let out = prepare_sandboxed_command("", &[], &SandboxWrapConfig::disabled()).unwrap();
        assert_eq!(out.program(), "");
        assert!(!out.is_sandboxed());
    }

    #[test]
    fn enabled_config_rejects_bad_commands_without_echoing_them() {
        for config in [seatbelt_config(), landlock_config()] {
            let err = prepare_sandboxed_command("", &[], &config).unwrap_err();
            assert_eq!(
                err,
                SandboxError::InvalidCommand(CommandProblem::EmptyProgram)
            );
            let err = prepare_sandboxed_command("to\0ol", &[], &config).unwrap_err();
            assert_eq!(
                err,
                SandboxError::InvalidCommand(CommandProblem::NulInProgram)
            );
            let secret = "TOKEN=hunter2\0";
            let err =
                prepare_sandboxed_command("tool", &args(&["ok", secret]), &config).unwrap_err();
            assert_eq!(
                err,
                SandboxError::InvalidCommand(CommandProblem::NulInArgument(1))
            );
            assert!(!err.to_string().contains("hunter2"), "{err}");
        }
    }

    #[test]
    fn seatbelt_off_macos_fails_closed_for_every_other_host() {
        let policy = seatbelt_config().policy().unwrap().clone();
        for host in [HostOs::Linux, HostOs::Windows, HostOs::Other] {
            let err = prepare_for_host(host, "tool", &[], &policy).unwrap_err();
            assert_eq!(
                err,
                SandboxError::UnsupportedBackend {
                    backend: SandboxBackend::Seatbelt,
                    host: HostName(host),
                    reason: SEATBELT_OFF_MACOS,
                }
            );
        }
    }

    #[test]
    fn landlock_off_linux_fails_closed_for_every_other_host() {
        let policy = landlock_config().policy().unwrap().clone();
        for host in [HostOs::MacOs, HostOs::Windows, HostOs::Other] {
            let err = prepare_for_host(host, "tool", &[], &policy).unwrap_err();
            assert!(
                matches!(
                    err,
                    SandboxError::UnsupportedBackend {
                        backend: SandboxBackend::Landlock,
                        ..
                    }
                ),
                "{err:?}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn landlock_on_linux_validates_then_refuses_to_run_unconfined() {
        // Invalid policy: reported as such.
        let err = prepare_sandboxed_command("/bin/true", &[], &landlock_config()).unwrap_err();
        assert!(matches!(err, SandboxError::InvalidPolicy(_)), "{err:?}");

        // Valid policy: still refused, because enforcement is not wired.
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        let policy = LandlockPolicy::new(work.to_str().unwrap(), 6)
            .home_dir(root.join("home").to_str().unwrap())
            .network(NetworkAccess::Denied);
        let err = prepare_sandboxed_command("/bin/true", &[], &SandboxWrapConfig::enabled(policy))
            .unwrap_err();
        assert_eq!(
            err,
            SandboxError::UnsupportedBackend {
                backend: SandboxBackend::Landlock,
                host: HostName(HostOs::Linux),
                reason: LANDLOCK_NOT_WIRED,
            }
        );
    }

    #[test]
    fn landlock_loopback_policy_is_never_passed_through() {
        let config = SandboxWrapConfig::enabled(
            LandlockPolicy::new("/w", 6)
                .home_dir("/h")
                .network(NetworkAccess::Loopback),
        );
        assert!(prepare_sandboxed_command("tool", &[], &config).is_err());
    }

    #[test]
    fn policy_reports_its_backend() {
        assert_eq!(
            seatbelt_config().policy().unwrap().backend(),
            SandboxBackend::Seatbelt
        );
        assert_eq!(
            landlock_config().policy().unwrap().backend(),
            SandboxBackend::Landlock
        );
    }

    #[test]
    fn unsupported_error_text_names_backend_and_host() {
        let err = unsupported(
            SandboxBackend::Seatbelt,
            HostOs::Windows,
            SEATBELT_OFF_MACOS,
        );
        let text = err.to_string();
        assert!(text.contains("seatbelt"), "{text}");
        assert!(text.contains("windows"), "{text}");
    }
}
