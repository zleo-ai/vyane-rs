![Vyane — Open-Source Multi-Model Routing Engine](assets/readme-hero.webp)

# Vyane

**Run coding agents and model APIs through one Rust CLI.**

[English](README.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [Português (Brasil)](README.pt-BR.md)

For developers who use more than one coding agent or model provider: give your targets names, send a task to one or several, and keep the results and attempt history together. Use Claude Code or Codex CLI for coding tasks, or call a model API directly for text responses.

> **Early development.** Source installation only across an 18-crate Rust workspace (`0.1.0`, MSRV Rust 1.88, MIT OR Apache-2.0); APIs are unstable and some capabilities remain partial, unwired library modules, or missing. Native session resume and automatic restart replay are not complete. See [current boundaries](docs/PROJECT-STATUS.md).

## See it run

[Run the terminal demo](docs/EXAMPLES.md): the installed CLI dispatches a task, broadcasts to two targets, then recovers from a scripted primary failure. It uses local HTTP fixtures, needs no keys, and makes no live-model calls.

```text
Local HTTP fixtures only; no live model calls.
dispatch: fixture: chat-model; recorded attempts=1
broadcast: 2 separate successful results (chat-model, review-model)
failover: fixture: review-model; recorded attempts=2
```

## Three ways to use it

| When you want to… | Use | What you get |
| --- | --- | --- |
| Run a task with a chosen agent or model | [`dispatch --target chat`](docs/EXAMPLES.md#one-task-one-target) | One result and a local run record. Coding harnesses require separate installation and setup. |
| Compare answers to the same prompt | [`broadcast --targets chat,review`](docs/EXAMPLES.md#one-prompt-several-targets) | Concurrent runs with separate results; you judge the answers. |
| Try a configured backup when a call fails | [`dispatch --target resilient`](docs/EXAMPLES.md#an-explicit-backup) | An ordered failover chain for eligible errors, with each attempt recorded. This is not session handoff. |

## Quickstart

**1. Install from source.** Requires stable Rust/Cargo (minimum Rust 1.88) and a C/C++ build toolchain. CI checks Linux, macOS and Windows builds/tests. On Windows, follow the [MSVC setup and feature boundaries](docs/WINDOWS.md); full Windows feature parity is not claimed.

```sh
git clone https://github.com/zleo-ai/vyane-rs.git
cd vyane-rs
cargo install --locked --path crates/vyane-cli --root ./target/install
VYANE="$PWD/target/install/bin/vyane"
"$VYANE" --version
```

Expected version: `vyane 0.1.0`. The binary stays inside this checkout, so an existing `vyane` on your PATH is not replaced. Keep this shell open.

**2. Get a first result without keys.** The bundled example only previews routing; it sends no model request.

```sh
"$VYANE" --config docs/examples/offline.toml check
"$VYANE" --config docs/examples/offline.toml route "Explain this function" --json
```

Look for the `offline` profile and `"selection_key": "offline"` in the JSON. Its endpoint is deliberately invalid; do not dispatch to it.

**3. Connect your own target.** Follow [provider setup](docs/QUICKSTART.md#configure-a-real-target), then try the [three examples](docs/EXAMPLES.md). Supply your own model access and credentials; real calls may incur provider charges. The offline preview does not validate a live provider.

## What works today

### Wired CLI and active runtime

| Available in the CLI and wired runtime | Boundary |
| --- | --- |
| Dispatch, broadcast, explicit failover, and streaming (`dispatch`, `broadcast`, `--stream`) | Direct HTTP returns model text. It does not attach local files or provide shell tools. Default dispatch is `Dispatcher::dispatch`: zero same-target retries and no supervision monitor. `Dispatcher::dispatch_with_options` adds those controls only when a Rust caller sets `DispatchExecutionOptions`. |
| `init` and `profile` | `vyane init` publishes a starter file through `render_starter_config_toml` and `write_starter_config`. `vyane profile list`, `show`, `plan`, and `write` read non-secret metadata, print `plan_profile_activation`, or edit one existing profile through `apply_profile_edit`. They do not start a harness. |
| Claude Code and Codex CLI, plus one explicit harness when you opt in | Default pools are Claude Code and Codex CLI subprocesses, not Codex App Server RPC and not a Claude Agent SDK. Launch uses `vyane_core::binaries`: Windows `PATHEXT` executables, no script-host or implicit-current-directory lookup, forwarding `.cmd`/`.bat` unwrap, and BatBadBut refusal. `dispatch --allow-explicit-harness` admits one non-`auto` target of `opencode`, `cursor-cli`, `grok-build`, `kimi-code`, `codebuddy`, or `agy` through `AssemblerFactory::make_explicit`. The flag is rejected for `--target auto`, `--stream`, `--detach`, and any failover chain that contains an explicit-only harness. You supply the CLI. The adapter does not install an OS sandbox. On Windows, `GrokBuildHarness` `Write` and `Full` store the prompt in a private temp file outside every git work tree and pass `--always-approve`. `ReadOnly` is refused before spawn. `AgyHarness` still needs Linux `bwrap`. |
| Profile routing, local history, archives, and quota file views | `route`, `check`, `history` (`--stats`, `--outcomes`, `--include-archives`, `--provenance`), `archive`, `export`, `clean`, `feedback`, `quota-snapshot`, `quota fee`, and `quota equiv`. Routing follows your configuration. `--provenance` is read-only and does not change stored `cost_usd`. `quota-snapshot` prints `quota_snapshot_read_view` and does not probe a provider. `quota fee` and `quota equiv` call `subscription_fee` and `quota_equiv` on a file you pass. Routing and cost accounting do not call them. |
| Windows Job Object containment, loopback daemon stop, and `securefile` | Harness spawn (`spawn_with_job`) and `vyane goal verify` `cmd:` criteria (`popen_contained`) place the child in a `JobObject` with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`. `EnvPolicy` matches Windows names ASCII-case-insensitively. Only `vyane daemon stop` calls `kill_exact_process_by_fingerprint`. Windows `vyane daemon` listens with `LoopbackDatagramListener`; stop sends `stop:<instance_id>` through `send_loopback_datagram`, then force-kills only when the recorded `windows:<boot id>:<creation FILETIME>` birth fingerprint still matches. A missing fingerprint refuses that force kill. `vyane task cancel` does not call that function. A durable record is checked with `verify_controller_identity` (birth fingerprint) and a legacy status file with `verify_identity` (start time). Both then call `signal_group`, which does nothing off Unix, so Windows `vyane task cancel` does not terminate the worker. `FsSessionStore`, daemon control files, and the SQLite stores in `vyane-task`, `vyane-message`, `vyane-agent`, and `vyane-goal` use `vyane_core::securefile` (private DACL, symlink and mount-point junction refusal). There is no Windows OS sandbox. `vyane acp` does not attach a Job Object. See [Windows boundaries](docs/WINDOWS.md). |
| CLI, REST, MCP, and local workflow, goal, and inbox entry points | `vyane serve` (bearer-authenticated loopback REST), `vyane mcp` (12 stdio tools because the CLI enables workflow control; `VyaneMcpServer::new` exposes 9) and `vyane mcp-smoke`, `vyane daemon`, `vyane workflow`, `vyane goal`, `vyane a2a` (local SQLite inbox), `vyane presence`, `vyane waiting`, `vyane liveness sandbox-orphans`, and `vyane acp` (canned stdio stub). The Linux daemon also opens `DaemonAgentHost`. A Windows daemon runs workflows, `resident_broker`, and optional goals, not that host. `sandbox-orphans` is a procfs read and is unavailable on non-Linux hosts unless you pass a proc root. See the [CLI guide](docs/CLI-GUIDE.md). |

### Opt-in checks and unwired library modules

These pieces are in the workspace. The ones in the first rows have a real function call. Default CLI dispatch does not turn them on, and the configuration model has no field that does. The later rows have no product caller.

| Crate / module | What this commit actually calls |
| --- | --- |
| `security::scan_text` and `policy::check_policy` | `enforce_pre_dispatch_security` and `enforce_pre_dispatch_policy` run inside `VyaneService::dispatch_with_options` when `ServiceDispatchOptions.security` or `.policy` is set. `vyane dispatch` and `vyane serve` call `dispatch` / `Dispatcher::dispatch` and leave those fields empty. |
| `caller_exclusion::effective_exclusions` | `effective_caller_exclusions` and `route_task_with_exclusions` call it. `plan_dispatch` uses `route_task` and does not. No CLI command calls the exclusion route. |
| `assert_resume_handle` | Grammar check in `vyane_core::session_handle`: 1–256 adapter characters, no leading `-`, and a hyphenated UUID when the harness is `cursor`, `cursor-cli`, or `cursor-agent`. It does not resume a session. No harness or CLI file calls it. |
| `vyane-ledger::{audit,directory_lock}` | Audit rows and the checkout lock run only when `dispatch_with_options` sets `audit_path` or `directory_lock`. The CLI and the default dispatch do not. |
| `vyane-router::{dag,decompose}` | Kahn layers and a decomposition parser. Not called by `vyane route`, workflows, or the CLI. |
| `vyane-harness::agents_md` | `collect_agents_md` and `build_agents_md_context` are tested. Spawn does not inject the text. |
| `refresh_failures`, `QuotaSnapshotRunner`, `endpoint_identity`, `transport_capability`, `collab::RoundRecord`, `GenericCliHarness` | Compiled and tested. No product caller on the paths above. |

Resident execution, durable workflows, and local goals are evolving. Native runs on the Linux daemon are fresh and sessionless. Native approval resume, native session resume, and automatic restart replay remain open. Owner fields and loopback authentication do not provide hostile same-user or multi-user isolation. See [status and limits](docs/PROJECT-STATUS.md).

## Go deeper

- [Documentation site](https://docs.zleo.ai/vyane/open-source) · [Architecture and target model](docs/ARCHITECTURE.md) · [Configuration reference](profiles.example.toml) · [CLI, REST and MCP guide](docs/CLI-GUIDE.md)
- [Windows build and boundaries](docs/WINDOWS.md) · [Capability matrix and reproducible evidence](docs/PROJECT-STATUS.md#relationship-to-python-vyane) · [Roadmap](docs/ROADMAP.md)
- [Changelog](docs/CHANGELOG.md) · [Version and release policy](docs/RELEASING.md)

<details>
<summary>Evidence snapshot</summary>

The [public capability matrix](docs/parity/ORIGINAL-VYANE-PARITY.md) tracks 53 capabilities across eight domains: 7 implemented, 25 partial, 10 missing, 9 deliberately different or awaiting a decision, and 2 planned. The [sanitized manifest](docs/parity/fixtures/v1/manifest.json) contains 44 cases in 5 suites: 30 normalized matches and 14 open differences. These bounded checks are not a whole-system parity percentage.

</details>

This is the public Rust implementation of capabilities from the original private Python Vyane system. It is not a drop-in replacement: commands, configuration, stored sessions and workflows need individual migration checks. Do not share state directories without a documented migration path. Public contributors do not need the private source.

## Contribute and get help

Try an example, report a reproducible problem, improve a translation, or tackle a documented gap. Check [Issues](https://github.com/zleo-ai/vyane-rs/issues) and [open PRs](https://github.com/zleo-ai/vyane-rs/pulls), then read [CONTRIBUTING.md](CONTRIBUTING.md) and [AGENTS.md](AGENTS.md). Include a source revision and sanitized output; omit keys, private prompts and personal paths. Report vulnerabilities through [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option. Contributions use the same terms.

---

Source baseline: `02e9a8e` · Workspace: `0.1.0` (18 crates, MSRV Rust 1.88) · Updated: 2026-12-01. English is authoritative; see [translation coverage and review status](docs/TRANSLATING.md). Roadmap milestones are not published releases.
