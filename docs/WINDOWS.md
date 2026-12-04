# Windows build and test gate

Use stable Rust with the `x86_64-pc-windows-msvc` host, Visual Studio 2022
Build Tools (Desktop development with C++), and a Windows SDK. From PowerShell
in the checkout root:

```powershell
. ./scripts/windows-msvc.ps1
rustc -vV
cargo -V
cargo build --workspace --locked
```

The script discovers the installed tools with `vswhere`, enters the x64 VS
developer environment (including SDK libraries), and explicitly selects MSVC
`link.exe` for Cargo. It changes only the current process environment, never
the system PATH. Git's `usr/bin/link.exe` is GNU's file-link utility and cannot
link MSVC objects. Setting just a linker path without SDK/library discovery is
not sufficient. Missing prerequisites are reported; the script installs nothing.

The compilation and test gate does not imply full Windows feature support.
POSIX process groups, `waitid`, Linux pinned workdirs, and the bubblewrap
native sandbox are still absent. Windows does implement Job Object containment,
birth-fingerprint termination, loopback daemon stop, and `securefile` privacy
checks. Those controls are not an OS sandbox. See the boundary below.

## Offline checks and platform coverage

After initializing MSVC, run the normal contributor checks:

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --no-fail-fast --locked
```

CI isolates `TEMP`, `TMP`, `TMPDIR`, user configuration directories and
`VYANE_DATA_DIR` beneath a dedicated runner temporary root. For local tests,
set those variables to disposable directories too, while preserving
`CARGO_HOME` and `RUSTUP_HOME` so the installed compiler remains discoverable.
The portable native CLI fixture compiles a std-only Rust executable with the
installed `rustc`; it needs no vendor CLI, account or shell script.

Windows CI runs the workspace without `vyane-cli`, then runs that package with
`--test-threads=1`. CLI fixtures launch real binaries; overlapping those
processes can exhaust Windows memory commitment on large hosts. Use the same
two invocations if a local full-suite run reports OS error 1455 or
`STATUS_COMMITMENT_LIMIT`. Every applicable test still runs.
Under compiler memory pressure, set `$env:CARGO_BUILD_JOBS = '1'` in the
current shell to reduce peak build memory without changing system settings.

```powershell
cargo test --workspace --exclude vyane-cli --no-fail-fast --locked
if ($LASTEXITCODE -ne 0) { throw 'Workspace tests failed' }
cargo test -p vyane-cli --no-fail-fast --locked -- --test-threads=1
if ($LASTEXITCODE -ne 0) { throw 'CLI tests failed' }
```

Windows runs the applicable SQLite, JSONL, session, routing, direct HTTP, and
CLI contracts. The platform split in source is:

- `cmd:` goal criteria run on Windows. `vyane-goal` `verify_command` calls
  `vyane_core::proc::popen_contained`, which creates the child suspended in a
  new process group, assigns a `JobObject` with
  `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, and resumes it. Cancel and timeout call
  `kill_process_tree` (`TerminateJobObject` while the job handle is open).
  Success and failure can mark the criterion satisfied or unsatisfied. Hosts
  that are neither Unix nor Windows, and Unix variants without `waitid`
  `WNOWAIT`, still return inconclusive and do not mark the criterion
  satisfied. Several pursuit and detach acceptance tests remain `cfg(unix)`
  and do not certify those Unix lifecycle cases on Windows.
- Harness children take the same kind of job from
  `vyane-harness` `spawn_with_job` / `attach_child_to_job`. After the direct
  child exits, `cleanup_residual_job` polls `JobObject::active_processes` and
  can call `TerminateJobObject`. This is tree containment for that spawn. It
  is not a Linux pid-namespace or bubblewrap sandbox.
- `vyane task cancel` does not terminate a Windows worker.
  `kill_exact_process_by_fingerprint` is not on this path. A durable SQLite
  record is checked with `verify_controller_identity` (the recorded birth
  fingerprint). A legacy status file is checked with `verify_identity` (start
  time, not that fingerprint). Nested-harness cleanup uses
  `verify_controller_identity` as well. After a match, those paths call
  `signal_group`. Off Unix, `signal_group` and `signal_process` are empty:
  they do not deliver a signal. Windows cancellation that actually kills a
  detached task is not implemented.
- The only production call of `kill_exact_process_by_fingerprint` is
  `vyane daemon stop`. The fingerprint form is
  `windows:<boot id>:<creation FILETIME>`. A mismatched boot id or creation
  time does not kill. `process_birth_fingerprint` records that identity.
  On non-Windows hosts the function returns false and does not kill.
- `vyane daemon start` on Windows binds
  `vyane_core::localipc::LoopbackDatagramListener` at the control port before
  it publishes the daemon descriptor. `vyane daemon stop` sends
  `stop:<instance_id>` with `send_loopback_datagram`, waits, and only then
  falls back to `kill_exact_process_by_fingerprint`. A missing birth
  fingerprint refuses the force kill. Control directories and files go through
  `vyane_core::securefile` (`make_private`, `private_problem`, `replace`,
  `fsync_directory`). This path is not the old fail-closed "unverifiable
  sidecar kept forever" behavior.
- `securefile` treats a symlink or a mount-point junction at the leaf as a
  link and rejects it. Privacy on Windows is the owner plus a DACL whose allow
  entries are the current user, SYSTEM, Administrators, or OWNER RIGHTS. SQLite
  openers in `vyane-task`, `vyane-message`, `vyane-agent`, and `vyane-goal`,
  and `FsSessionStore`, use these helpers. That is not a claim that every
  reparse point or every inherited ACE has been given a Unix-mode equivalent.
- `EnvPolicy` matches Windows variable names ASCII-case-insensitively. POSIX
  matching stays case-sensitive.
- `vyane liveness sandbox-orphans` reads a procfs tree. Without an explicit
  `--proc-root` on a non-Linux host, `scan_codex_sandbox_orphans` returns
  `proc_unavailable`. It does not list or stop Windows job descendants.
- `vyane acp` is a canned stdio stub. It spawns no process and does not import
  `JobObject`.
- The resident AgentRun host is Linux-only: `daemon_agent` is
  `cfg(target_os = "linux")`. A Windows `vyane daemon` still runs the workflow
  supervisor, `resident_broker`, and an optional goal supervisor.
- Native command tools and `AgyHarness` require Linux bubblewrap. The non-Unix
  harness spawn path drops the pinned workdir descriptor, the seccomp filter,
  and the command file descriptors used by the Linux native lane. There is no
  Windows AppContainer, restricted token, or Landlock equivalent in this tree.

The Windows CI lane is a hard failure gate. Linux and macOS retain their
existing test process splits and Linux sandbox prerequisites.
