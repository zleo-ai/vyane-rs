# Project status and migration boundaries

Capability snapshot: source `02e9a8e` on 2026-12-01. The previous snapshot in this file was `fe43941` on 2026-10-15. Platform build and test gates follow the current [CI workflow](../.github/workflows/ci.yml). See the [README](../README.md) for the short introduction and [WINDOWS.md](WINDOWS.md) for the Windows process-control boundary.

## Availability

This is an early, source-build project with unstable APIs. The workspace version is **0.1.0** (`rust-version` 1.88). Git tag `v0.1.0` names that source snapshot; it is not a crates.io release. Roadmap labels such as v0.2–v0.4 remain implementation milestones, not the next package numbers. See [VERSIONING.md](VERSIONING.md). Use the [source quickstart](../README.md#quickstart). Registry installation is not a verified distribution path. The publication order includes all 18 workspace crates. Uploading them still needs the separate publish approval in [RELEASING.md](RELEASING.md).

The workspace members are `vyane-core`, `vyane-agent`, `vyane-message`, `vyane-goal`, `vyane-quota`, `vyane-task`, `vyane-config`, `vyane-provider`, `vyane-protocol`, `vyane-harness`, `vyane-kernel`, `vyane-ledger`, `vyane-broker`, `vyane-router`, `vyane-workflow`, `vyane-service`, `vyane-mcp`, and `vyane-cli`.

CI checks Linux, macOS and Windows builds/tests; some resident execution and sandbox features are Linux-specific. The [Windows gate](WINDOWS.md) covers compilation and offline tests, with explicit process-control and security restrictions; full Windows feature support is not claimed. Model access, credentials and any coding-agent CLI must be supplied separately. Provider calls may incur costs; building and the [offline checks](QUICKSTART.md#first-run-without-credentials) do not call models.

## What the CLI and resident daemon call

| Surface | Wired on this commit |
| --- | --- |
| `dispatch`, `broadcast`, `route`, `check` | Default dispatch uses `Dispatcher::dispatch`. Automatic routing uses `route_task` through `plan_dispatch`. Direct HTTP returns model text. It does not attach local files or provide shell tools. |
| `init`, `profile` | `vyane init` publishes a starter file through `render_starter_config_toml` and `write_starter_config`. `vyane profile` lists and shows non-secret metadata, prints `plan_profile_activation`, and edits an existing profile through `apply_profile_edit`. These commands do not start a harness. |
| Claude Code and Codex CLI | `concrete_harness` builds `ClaudeCodeHarness` and `CodexCliHarness` only. Launch goes through `vyane_core::binaries`: Windows `PATHEXT` executables, no script-host or implicit-current-directory lookup, forwarding `.cmd`/`.bat` unwrap, and BatBadBut refusal. |
| `--allow-explicit-harness` | One named non-`auto` target whose harness is `opencode`, `cursor-cli`, `grok-build`, `kimi-code`, `codebuddy`, or `agy`, assembled by `AssemblerFactory::make_explicit`. The flag is rejected for `--target auto`, `--stream`, `--detach`, and any failover chain that contains an explicit-only harness. `route`, broadcast, and the default pools do not admit these harnesses. `GenericCliHarness` stays caller-constructed and is outside that matrix. |
| History and local files | `history`, `export`, `archive`, `clean`, `feedback`, `sessions`, and `session`. |
| Loopback and stdio | `serve` is bearer-authenticated loopback REST. `vyane mcp` calls `run_stdio_with_workflow_control` and exposes 12 tools. `VyaneMcpServer::new` removes `vyane_workflow_submit`, `vyane_workflow_status`, and `vyane_workflow_cancel`, leaving 9. `mcp-smoke` checks stdio startup. |
| Durable local work | `workflow`, `goal`, `task`, `review`, `a2a` (a local SQLite inbox, not A2A HTTP), `presence`, `waiting`, `quota-snapshot`, `quota fee`, and `quota equiv`. |
| `daemon` | `run`, `start`, `status`, and `stop`. On every host the foreground daemon opens the workflow supervisor, `resident_broker`, and an optional goal supervisor. `daemon_agent` and `DaemonAgentHost::open` are compiled only for `target_os = "linux"`. |
| `liveness sandbox-orphans` | Read-only procfs scan through `scan_codex_sandbox_orphans`. On a non-Linux host with no `--proc-root` the report is unavailable (`proc_unavailable`). It does not signal a process, and it is not a Windows Job Object scanner. |
| `acp` | Canned stdio stub. It answers `initialize` and `session/new`, then streams a plan, framed echo, and a demo tool call. `session/cancel` during the turn stops it. It does not load configuration, dispatch, call a model, or create a database. It does not spawn a child and does not attach a Job Object. |

`quota-snapshot` prints `quota_snapshot_read_view`. It does not probe a provider and does not construct `QuotaSnapshotRunner`. `vyane quota fee` and `vyane quota equiv` are read-only views: they call `subscription_fee` and `quota_equiv` on a file the caller passes. Routing and cost accounting do not call those modules.

Native runs opened by the Linux daemon host are fresh and sessionless (`FreshNativeAgentOperation`). Native approval resume, native session resume, and automatic restart replay are not implemented. Owner fields and loopback authentication do not provide hostile same-user or multi-user isolation.

Windows process-tree containment for harness spawn and `cmd:` checks, exact `vyane daemon stop` (`kill_exact_process_by_fingerprint` after the loopback stop datagram), and private-file checks are implemented. Windows `vyane task cancel` checks identity and then calls `signal_group`, which does not terminate the worker. A Windows OS sandbox is not. See [WINDOWS.md](WINDOWS.md).

## Opt-in Rust call sites

These functions live in product crates and have callers. `vyane dispatch`, `vyane serve`, and `plan_dispatch` do not pass the options that turn them on. The configuration model has no field that sets them.

| Call | Gate on this commit |
| --- | --- |
| `vyane_config::security::scan_text` | `enforce_pre_dispatch_security` inside `VyaneService::dispatch_with_options` runs when `ServiceDispatchOptions.security` is set, or when `ServiceDispatchOptions.policy.security` is set. A `block` finding fails before a checkout lock or a spawn. |
| `vyane_config::policy::check_policy` | `enforce_pre_dispatch_policy` in that same method runs when `ServiceDispatchOptions.policy` is `Some`, once per failover leg. |
| `vyane_config::caller_exclusion::effective_exclusions` | `effective_caller_exclusions` and `route_task_with_exclusions` call it. `plan_dispatch` calls `route_task`, which does not. No CLI command calls `route_task_with_exclusions`. |
| `vyane_ledger::audit` and `acquire_directory_lock_async` | The same `dispatch_with_options` path writes audit rows when `audit_path` is set and takes a checkout lock when `directory_lock` is set. `VyaneService::dispatch` leaves both unset. |
| `Dispatcher::dispatch_with_options` | Kernel same-target retries and supervision. `DispatchExecutionOptions::default` is zero retries and no monitor, which is what `Dispatcher::dispatch` uses. `classify_attempt_retry` is exported from `vyane-service` and tested there. Dispatch does not call it. |

`assert_resume_handle` in `vyane_core::session_handle` accepts or rejects one string. A non-empty handle must be 1–256 characters from the adapter alphabet and must not start with `-`. When the harness name is `cursor`, `cursor-cli`, or `cursor-agent`, the handle must also be a hyphenated UUID. An empty or all-whitespace value returns an empty string. The function does not resume a session, store a checkpoint, or build a command line. No harness or CLI file calls it.

## Libraries with no product caller

| Module | Boundary |
| --- | --- |
| `vyane-router::{dag,decompose}` | Kahn layers and a decomposition parser. `decompose` calls `dag`. `vyane route`, workflows, and the CLI do not. |
| `vyane-harness::agents_md` | `collect_agents_md` and `build_agents_md_context` read bounded `AGENTS.md` files. Only the harness tests call them. Spawn does not inject the text. |
| `vyane-kernel::collab` | `RoundRecord` stores a caller-supplied round. Nothing outside that module constructs one. |
| `vyane-quota::refresh_failures` | Consecutive refresh-failure counter. No caller outside the module. |
| `vyane-quota::QuotaSnapshotRunner` | Connector runner. `vyane quota-snapshot` does not construct it. |
| `vyane-provider::{endpoint_identity,transport_capability}` | Credential-free endpoint coordinates and an adapter/transport predicate. Callers are the provider tests. |
| `GenericCliHarness` | Caller-constructed template. Provider configuration and the pools do not select it. |

## Still missing

- A Windows equivalent of the Linux bubblewrap native sandbox. `AgyHarness` fails closed when `bwrap` is missing or the host is not Linux. `NativeCommandHostError::Unsupported` states that native command tools require x86_64 or aarch64 Linux bubblewrap confinement. The non-Unix branch of harness spawn drops the pinned workdir, seccomp filter, target environment, network channel, and native mount descriptors.
- Native session resume and automatic restart replay.
- An ACP server that dispatches a target. The shipped `vyane acp` command is the canned stub above, and it does not attach a Job Object.
- Caller exclusion on the automatic route the CLI uses. `route_task_with_exclusions` exists and is not that route.

## Crate wiring

| Crate | On this commit |
| --- | --- |
| `vyane-cli` | The commands in the tables above. |
| `vyane-core` | Targets, sessions, `EnvPolicy`, `binaries`, `proc` (including Windows `JobObject`), `localipc`, and `securefile` are on product paths. `assert_resume_handle` has no product caller. |
| `vyane-config` | Resolution is on the load path. `init_template`, `profile_writer`, and `profile_activation` are on `vyane init` and `vyane profile`. `security`, `policy`, and `caller_exclusion` are reached only through the opt-in service functions above. |
| `vyane-provider` | The registry is used when a target is resolved. `endpoint_identity` and `transport_capability` have no product caller. |
| `vyane-protocol` | OpenAI Chat, OpenAI Responses, and Anthropic Messages clients used by direct HTTP dispatch. |
| `vyane-harness` | Claude Code and Codex CLI on the default assembler. Six explicit adapters behind `--allow-explicit-harness`. Native command tools and the read-only bubblewrap view are Linux-only. `agents_md` is unused by spawn. |
| `vyane-kernel` | Dispatch, broadcast, capability admission, and the opt-in retry/supervision loop. `collab::RoundRecord` has no frontend. |
| `vyane-ledger` | The JSONL run ledger and session store are on the CLI path. Audit and the directory lock are opt-in on `dispatch_with_options`. |
| `vyane-router` | `route_task` is on `route` and automatic dispatch. `dag` and `decompose` are not. |
| `vyane-workflow` | The CLI and the daemon supervisor. |
| `vyane-goal` | The CLI and the daemon supervisor. Windows `cmd:` verification uses `popen_contained`. |
| `vyane-task` | Detached `vyane task` records. Windows `vyane task cancel` checks a birth fingerprint on the durable path, or start time on the legacy status path, then calls `signal_group`. Off Unix that call does not terminate the worker, and it does not use `kill_exact_process_by_fingerprint`. |
| `vyane-agent` | Durable AgentRun store. The resident host that executes it is compiled only for Linux. |
| `vyane-message` | Local message rows. `vyane a2a` is that same-machine inbox, not HTTP A2A. |
| `vyane-broker` | `resident_broker` runs inside `vyane daemon` on every host, including Windows. |
| `vyane-quota` | `quota fee` and `quota equiv` read a caller-supplied file. `quota-snapshot` prints a freshness view. `refresh_failures` and `QuotaSnapshotRunner` are not on those commands. |
| `vyane-service` | Load, plan, dispatch, the explicit factory, the daemon broker, and the opt-in security, policy, lock, and audit method. |
| `vyane-mcp` | Stdio tools. The CLI server enables the three workflow-control tools. The constructor without that port does not. |

## Coding-agent integration

At this source baseline, the Rust adapters launch CLI subprocesses:

- [CodexCliHarness](../crates/vyane-harness/src/codex_cli.rs) invokes Codex CLI execution and resume commands. It is not a Codex App Server JSON-RPC client.
- [ClaudeCodeHarness](../crates/vyane-harness/src/claude_code.rs) invokes Claude Code print and stream-json modes. It is not a direct Claude Agent SDK integration.
- Vyane's [native turn driver](../crates/vyane-harness/src/native/turn_driver.rs) is its own bounded model and tool loop. The Linux daemon can run a fresh sessionless native lane through `FreshNativeAgentOperation`. That lane is not a vendor Agent SDK, and it does not resume a native session.

`GrokBuildHarness` is explicit-only. On Windows, `Write` and `Full` store the prompt in a private temporary file that must sit outside every git work tree, and the launch passes `--always-approve`. `ReadOnly` is refused before spawn on every host. Callers reach it with `--allow-explicit-harness`, not through the default pool.

CLI fixture tests do not certify all upstream CLI versions, models, or provider combinations. Real vendor CLI smoke tests are separate and ignored by default. The README demo uses local scripted HTTP responses. This documentation update claims no new live-provider or live-harness acceptance.

## Relationship to Python Vyane

This repository is the public Rust implementation of capabilities from the original private Python Vyane system. It is not a drop-in replacement: Python commands, configuration, stored sessions, workflows, and operational integrations must be checked individually before migration. Do not point both implementations at the same state directory without a documented migration path.

The [public capability matrix](parity/ORIGINAL-VYANE-PARITY.md) still records its 2026-07-13 census, including the edits that file already names: 53 capabilities, 7 implemented, 25 partial, 10 missing, 9 deliberately different or awaiting a decision, and 2 planned. This status page does not recompute that census against `02e9a8e`. The [sanitized manifest](parity/fixtures/v1/manifest.json) contains 44 cases in 5 suites: 30 `normalized_exact` rows and 14 `open_difference` rows. These are bounded behavior checks, not a whole-system parity percentage. Recompute the public Rust evidence with:

```sh
python3 .github/scripts/parity-report.py --format markdown
```

This runs Rust fixture checks and validates the stored sanitized attestation. It does not run the private reference implementation. Public contributors do not need access to private source. See the [roadmap](ROADMAP.md) for open work and the [changelog](CHANGELOG.md) for changes in the public repository.
