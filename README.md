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
| Dispatch, broadcast, explicit failover and streaming (`dispatch`, `broadcast`, `--stream`) | Direct HTTP returns model text; it does not attach local files or provide shell tools. Opt-in kernel retry/supervision controls (`Dispatcher::dispatch_with_options`) and service caller-exclusion/retry helpers exist as opt-in Rust APIs without changing default CLI dispatch. |
| Claude Code and Codex CLI adapters with BatBadBut-safe launch | CLI subprocesses, not Codex App Server RPC or a direct Claude Agent SDK integration. Harness probing and spawning delegate to `vyane_core::binaries` (enforcing Windows `PATHEXT` executables, blocking script-host and implicit-CWD lookups, unwrapping pure forwarding `.cmd`/`.bat` shims, and refusing unsafe batch launches). You supply the CLI and access; the harness enforces its sandbox. |
| Profile-based routing, local history, ledger archives and provenance | `route`, `check`, `history` (`--stats`, `--outcomes`, `--include-archives`, `--provenance`), `archive` (monthly `.jsonl.gz` rotation), `export`, `clean`, and `feedback`. Routing follows your configuration and does not guarantee answer quality; `--provenance` is read-only and does not change stored `cost_usd`. |
| Windows process-tree containment, `localipc` daemon stop and `securefile` permissions | On Windows, harness spawns and `vyane goal verify` (`cmd:` criteria) run inside `JobObject` process trees (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) with case-insensitive scrubbed `EnvPolicy`; `vyane task` uses Windows PID birth-fingerprint identity and single-handle exact kill; `vyane daemon start`/`stop` uses authenticated loopback datagram IPC (`vyane_core::localipc`) with birth-fingerprint fallback; session files (`FsSessionStore`), daemon control files, and SQLite stores (`vyane-task`, `vyane-message`, `vyane-agent`, `vyane-goal`) enforce `vyane_core::securefile` private DACLs and symlink/junction no-follow checks. Full Windows parity (such as Linux pinned workdirs and Bubblewrap native sandboxing) is not claimed; see [Windows boundaries](docs/WINDOWS.md). |
| CLI, REST, MCP and local workflow, goal and inbox entry points | `vyane serve` (bearer-authenticated loopback REST), `vyane mcp` (12 stdio tools) and `vyane mcp-smoke`, `vyane daemon`, `vyane workflow`, `vyane goal`, `vyane a2a` (local SQLite inbox), `vyane presence`, `vyane waiting`, `vyane liveness sandbox-orphans`, and `vyane acp` (canned stdio stub). Each entry point exposes a different subset; see the [CLI guide](docs/CLI-GUIDE.md). |

### Explicit-only adapters and unwired library modules

The following capabilities are merged, compiled and unit-tested inside the 18-crate Rust workspace, but are **not** out-of-the-box CLI commands or automatic routing pools:

| Crate / module | Library capability and wiring boundary |
| --- | --- |
| `vyane-harness` + `vyane-service::AssemblerFactory::make_explicit` | Caller-constructed explicit-only CLI adapters: `GrokBuildHarness` (including native Windows private temp-file prompt transport outside git work trees, `--always-approve` for `Write`/`Full`, and `ReadOnly` refused before spawn), `CursorCliHarness`, `KimiCodeHarness`, `OpencodeHarness`, `CodebuddyHarness`, `AgyHarness` (Linux Bubblewrap read-only view only), and `GenericCliHarness`. Excluded from default CLI profiles, `route`, `auto` dispatch, failover and broadcast pools. |
| `vyane-router::{dag, decompose}` | Kahn topological dependency-wave planner, task-decomposition JSON parser and merge-prompt builder. Unwired library only; not called by `vyane route`, workflows or the CLI. |
| `vyane-ledger::{audit, directory_lock}` | Owner-scoped no-follow JSONL audit logger (dispatch, security-scan and device events) and `fs4` checkout write lock. Unwired library only; not called by the CLI, daemon or `JsonlLedger`. |
| `vyane-quota::{quota_equiv, subscription_fee, refresh_failures}` | Local quota-sample and API-equivalent USD window estimator, subscription-fee proration and consecutive refresh-failure tracker. Unwired library only; not called by `vyane quota-snapshot`, routing, costs or the CLI. |
| `vyane-config::{profile_writer, profile_activation, init_template, security, policy}` | SHA-256 optimistic-concurrency atomic TOML profile writer (`.bak-*` backups and `securefile` atomic publish), four-layer activation planner, starter config template, linear-time prompt/secret scanner with redaction and fail-closed JSON policy rule engine (`ceiling ∩ role`). Unwired library only; not wired into `vyane-service` or the CLI. |

Resident execution, durable workflows and local goals are evolving. Native runs are fresh and sessionless; native approval/session resume and automatic restart replay remain open. Owner fields and loopback authentication do not provide hostile same-user or multi-user isolation. See [status and limits](docs/PROJECT-STATUS.md) before building on these surfaces.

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

Source baseline: `a409e89` · Workspace: `0.1.0` (18 crates, MSRV Rust 1.88) · Updated: 2026-11-29. English is authoritative; see [translation coverage and review status](docs/TRANSLATING.md). Roadmap milestones are not published releases.
