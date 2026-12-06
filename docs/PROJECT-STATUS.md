# Project status and migration boundaries

Capability snapshot: source `c9c346b` on 2026-12-07. The previous snapshot in this file was `fe43941` on 2026-10-15. Platform build and test gates follow the current [CI workflow](../.github/workflows/ci.yml). See the [README](../README.md) for the short introduction and [WINDOWS.md](WINDOWS.md) for the Windows process-control boundary.

## Availability

This is an early, source-build project with unstable APIs. The workspace version is **0.1.0** (`rust-version` 1.88). Git tag `v0.1.0` names that source snapshot; it is not a crates.io release. Roadmap labels such as v0.2–v0.4 remain implementation milestones, not the next package numbers. See [VERSIONING.md](VERSIONING.md). Use the [source quickstart](../README.md#quickstart). Registry installation is not a verified distribution path. The publication order includes all 18 workspace crates. Uploading them still needs the separate publish approval in [RELEASING.md](RELEASING.md).

The workspace members are `vyane-core`, `vyane-agent`, `vyane-message`, `vyane-goal`, `vyane-quota`, `vyane-task`, `vyane-config`, `vyane-provider`, `vyane-protocol`, `vyane-harness`, `vyane-kernel`, `vyane-ledger`, `vyane-broker`, `vyane-router`, `vyane-workflow`, `vyane-service`, `vyane-mcp`, and `vyane-cli`.

CI checks Linux, macOS and Windows builds/tests; some resident execution and sandbox features are Linux-specific. The [Windows gate](WINDOWS.md) covers compilation and offline tests, with explicit process-control and security restrictions; full Windows feature support is not claimed. Model access, credentials and any coding-agent CLI must be supplied separately. Provider calls may incur costs; building and the [offline checks](QUICKSTART.md#first-run-without-credentials) do not call models.

## What the CLI and resident daemon call

| Surface | Wired on this commit |
| --- | --- |
| `dispatch`, `broadcast`, `route`, `check` | Default dispatch uses `Dispatcher::dispatch`. Automatic routing uses `route_task` through `plan_dispatch`. Direct HTTP (OpenAI Chat, OpenAI Responses, Anthropic Messages) returns model text; it does not attach local files or provide shell tools. `--events ndjson` streams `vyane-dispatch-events.v1` JSON lines (`start`, `text_delta`, `reasoning_delta`, `tool_use`, `tool_result`, optional `usage`, terminal `result` or `error`). `--resume <native_session_id>` continues a single read-only CLI harness session (`claude-code`, `codex-cli`, `cursor-cli`, `grok-build`) checked by `validate_explicit_native_resume` and `vyane_core::assert_resume_handle`; it is rejected for `--target auto`, `--session`, `--detach`, failover chains, and non-read-only sandboxes. `--rules-manifest <PATH>` (or `VYANE_RULES_MANIFEST`, with optional `--rules-target`) loads schema-v1 declarative rules via `VyaneService::with_rules_manifest` on `dispatch`, `broadcast`, and `serve`, failing closed (exit 2) when invalid and performing zero I/O when omitted. |
| `init`, `profile` | `vyane init` publishes a starter file through `render_starter_config_toml` and `write_starter_config`. `vyane profile` lists and shows non-secret metadata, prints `plan_profile_activation`, and edits an existing profile through `apply_profile_edit`. These commands do not start a harness. |
| Claude Code and Codex CLI | `concrete_harness` builds `ClaudeCodeHarness` and `CodexCliHarness` on the default pool. Launch goes through `vyane_core::binaries` (Windows `PATHEXT` executables, no script-host or implicit-current-directory lookup, forwarding `.cmd`/`.bat` unwrap, and BatBadBut refusal). Both adapters stream `ReasoningDelta` and bounded `ToolResult` events (`ok` or bounded error, never tool output), and both prepend bounded workspace `AGENTS.md` instructions (4096 UTF-8 bytes, keeping nearer files when nested). `AssemblerFactory::check_target_capability` rejects base URLs with embedded userinfo and mismatched declared `adapter_provider`/`chat_transport` via `adapter_can_handle_chat_transport`, and assembly logs only sanitized `EndpointIdentity`. |
| `--allow-explicit-harness` | One named non-`auto` target whose harness is `opencode`, `cursor-cli`, `grok-build`, `kimi-code`, `codebuddy`, or `agy`, assembled by `AssemblerFactory::make_explicit`. Rejected for `--target auto`, `--detach`, and any failover chain that contains an explicit-only harness. Works with `--stream` and `--events`: `CursorCliHarness` and `GrokBuildHarness` stream `stream-json` (including reasoning deltas and bounded `ToolResult`), while non-streaming harnesses run without deltas. `route`, broadcast, and the default pools do not admit these harnesses. All five non-`agy` explicit adapters (`opencode`, `cursor-cli`, `grok-build`, `kimi-code`, `codebuddy`) share the bounded 4096-byte `AGENTS.md` preamble; `AgyHarness` and caller-constructed `GenericCliHarness` do not. |
| History and local files | `history` (`--stats`, `--outcomes`, `--include-archives`, `--provenance` via `vyane_ledger::pricing_source`), `export`, `archive` (sharing sibling lock `.{file}.vyane-lock` with `JsonlLedger`), `clean`, `feedback`, `sessions`, and `session`. |
| Loopback and stdio | `serve` is bearer-authenticated loopback REST (supporting `--rules-manifest` / `VYANE_RULES_MANIFEST`). `vyane mcp` serves 13 tools (with authenticated workflow control) over stdio by default, or over opt-in loopback HTTP/1.1 via `--http <ADDR>`, `--bearer-env <ENV_NAME>`, and `--http-path <PATH>` (`McpHttpServer`). `VyaneMcpServer::new` / `run_http` removes `vyane_workflow_submit`, `vyane_workflow_status`, and `vyane_workflow_cancel`, leaving 10. `mcp-smoke` checks stdio startup. |
| Durable local work | `workflow`, `goal`, `task`, `review`, `a2a` (a local SQLite inbox, not A2A HTTP), `presence`, `waiting`, `quota-snapshot`, `quota fee`, and `quota equiv`. |
| `daemon` | `run`, `start`, `status`, and `stop`. On every host the foreground daemon opens the workflow supervisor, `resident_broker` (`resident_broker_default` registers no delivery adapters by default), and an optional goal supervisor. `daemon_agent` and `DaemonAgentHost::open` are compiled only for `target_os = "linux"`. |
| `liveness sandbox-orphans` | Read-only procfs scan through `scan_codex_sandbox_orphans`. On a non-Linux host with no `--proc-root` the report is unavailable (`proc_unavailable`). It does not signal a process, and it is not a Windows Job Object scanner. |
| `acp` | Canned stdio stub by default. With all `VYANE_ACP_*` variables unset, `initialize` reports empty `sessionCapabilities` and `mcpCapabilities: {http:false, sse:false}`, `session/load`/`session/resume`/`session/fork`/`session/set_config_option` return method-not-found, and `session/prompt` streams a canned plan, framed echo, and demo tool call (`session/cancel` stops it). Opt-in environment gates (`VYANE_ACP_PERMISSION=ask` + `VYANE_ACP_PERMISSION_TIMEOUT_MS`, `VYANE_ACP_MCP_HTTP=1` via `AcpMcpBridge`, `VYANE_ACP_WARM_IDLE` via `WarmSessionManager`, `VYANE_ACP_JOB` via `reap_orphan_descendants`, and `VYANE_ACP_CONFIG=1`) stay off by default. Even with gates enabled, `vyane acp` does not load Vyane configuration, read provider credentials, dispatch a target, call a model, or open a state database. |

`quota-snapshot` prints `quota_snapshot_read_view`. It does not probe a provider and does not construct `QuotaSnapshotRunner`. `vyane quota fee` and `vyane quota equiv` are read-only views: they call `subscription_fee` and `quota_equiv` on a file the caller passes. Routing and cost accounting do not call those modules.

Native runs opened by the Linux daemon host are fresh and sessionless (`FreshNativeAgentOperation`). Logical-session native resume, native approval resume, Linux daemon native session resume, and automatic restart replay are not implemented. Owner fields and loopback authentication do not provide hostile same-user or multi-user isolation.

Windows process-tree containment for harness spawn and `cmd:` checks (including satisfied `cmd:` evidence re-runs), ACP opt-in warm-child orphan reaping, exact `vyane daemon stop` (`kill_exact_process_by_fingerprint` after the loopback stop datagram), sibling-lock ledger/audit concurrency, and private-file checks are implemented. Windows `vyane task cancel` checks identity and then calls `signal_group`, which does not terminate the worker. A Windows OS sandbox is not implemented. See [WINDOWS.md](WINDOWS.md).

## Opt-in Rust and cross-crate call sites

These capabilities have real product-crate callers when a Rust embedder or opt-in API enables them, while default CLI commands leave them off:

| Call | Gate on this commit |
| --- | --- |
| `vyane_config::security::scan_text` | `enforce_pre_dispatch_security` inside `VyaneService::dispatch_with_options` runs when `ServiceDispatchOptions.security` is set, or when `ServiceDispatchOptions.policy.security` is set. Recognizes GitHub fine-grained (`github_pat_`) and server (`ghs_`, `ghu_`) tokens in addition to `ghp_`/`gho_`. A `block` finding fails before a checkout lock or a spawn. |
| `vyane_config::policy::check_policy` | `enforce_pre_dispatch_policy` in that same method runs when `ServiceDispatchOptions.policy` is `Some`, once per failover leg. |
| `vyane_config::caller_exclusion::effective_exclusions` | `effective_caller_exclusions` and `route_task_with_exclusions` call it. `plan_dispatch` calls `route_task`, which does not. No CLI command calls `route_task_with_exclusions`. |
| `vyane_ledger::audit` and `acquire_directory_lock_async` | The same `dispatch_with_options` path writes audit rows (locking on sibling `.{name}.vyane-lock`) when `audit_path` is set and takes a checkout lock when `directory_lock` is set. `VyaneService::dispatch` leaves both unset. |
| `Dispatcher::dispatch_with_options` | Kernel same-target retries and supervision. `DispatchExecutionOptions::default` is zero retries and no monitor, which is what `Dispatcher::dispatch` uses. `classify_attempt_retry` is exported from `vyane-service` and tested there; default dispatch does not call it. |
| `vyane_workflow::workflow_plan_from_decomposition` | Calls `vyane_router::{topological_layers, route_task}` to compile a checked `DecompositionPlan` into a runnable `WorkflowPlan` (rejecting duplicate IDs, unknown dependencies, and cycles; preserving bindings in `DECOMPOSITION_JOURNAL_BINDING_KEY`). Not yet exposed as a CLI subcommand. |
| `vyane_quota::QuotaSnapshotRunner::{refresh, refresh_enriched}` | `refresh` feeds connector outcomes into a caller-owned `QuotaRefreshFailureTracker` (`refresh_failures`); `refresh_enriched` also allocates `subscription_fee` records and builds `quota_equiv` windows into `QuotaRefreshReport` / `QuotaEnrichment`. `vyane quota-snapshot`, routing, and cost accounting do not construct the runner. |
| `vyane_broker::{WakeConsumer, WakeDeliveryAdapter, WebhookWakeSink}` | Chains `validate_wake_envelope` and `WakePolicy` (fail-closed allowlist, bounded dedup, sliding-window storm control) into a pluggable `WakeSink`, exposed as a `DeliveryAdapter` for the broker pump. `WebhookWakeSink` posts over plain HTTP/1.1 to `127.0.0.1` / `[::1]` by default (explicit allowlisted hosts otherwise), rejecting userinfo, fragments, non-HTTP schemes, redirects, and proxies. `vyane daemon`'s `resident_broker_default` registers no delivery adapters by default. |

## Libraries with no product caller

| Module | Boundary |
| --- | --- |
| `vyane-protocol::GeminiClient` | Native Gemini `generateContent` and `streamGenerateContent` SSE (`StreamProtocol::Gemini`) HTTP client using `x-goog-api-key`. Compiled and tested; not yet a `vyane_core::Protocol` variant or wired into `AssemblerFactory` / CLI config. |
| `vyane-core::project_session_update` | Projects `Delta`, `ReasoningDelta` (`agent_thought_chunk`), `ToolUse`, `ToolResult` (`tool_call_update` with masked summary), and `Plan` (`PlanEntry`) onto ACP `session/update` notifications. Compiled and tested; not yet called by `vyane acp`. |
| `vyane-kernel::collab` | `RoundRecord` stores a caller-supplied round. Nothing outside that module constructs one. |
| `GenericCliHarness` | Caller-constructed template adapter (single-pass left-to-right `{key}` substitution). Provider configuration and the pools do not select it. |
| `vyane-core::{adapter_clock, path_map}`, `vyane-ledger::attachments`, `profile_activation::is_official_claude_login_profile` | Compiled and tested library modules with no product or CLI caller on the paths above. |

## Still missing

- OS-level sandboxing outside Linux bubblewrap: there is no Landlock, macOS Seatbelt, or Windows AppContainer / restricted-token sandbox in this tree. `AgyHarness` fails closed when `bwrap` is missing or the host is not Linux, `NativeCommandHostError::Unsupported` requires x86_64 or aarch64 Linux bubblewrap confinement, and the non-Unix branch of harness spawn drops the pinned workdir, seccomp filter, target environment, network channel, and native mount descriptors.
- Logical-session native resume, Linux daemon native session/approval resume, and automatic restart replay. (Explicit single-target `vyane dispatch --resume <native_session_id>` is wired for supported read-only CLI harnesses only.)
- A model-dispatching ACP runtime. `vyane acp` remains a canned stdio stub even when its opt-in `VYANE_ACP_*` runtime gates are turned on.
- Native Gemini protocol dispatch through `vyane_core::Protocol`, `AssemblerFactory`, and config profiles (`GeminiClient` exists in `vyane-protocol` only).
- Windows cancellation that terminates a detached `vyane task` worker (`vyane task cancel` still calls no-op `signal_group` off Unix).
- Caller exclusion on the automatic route the CLI uses (`route_task_with_exclusions` exists and is not called by `plan_dispatch`).
- CLI and daemon wiring for decomposition-to-workflow compilation and broker wake delivery adapters.

## Crate wiring

| Crate | On this commit |
| --- | --- |
| `vyane-cli` | The commands in the tables above, including `--events ndjson`, `--resume`, `--allow-explicit-harness` (with streaming), `--rules-manifest`, `mcp --http`, and opt-in `VYANE_ACP_*` stub gates. |
| `vyane-core` | Targets, sessions, `assert_resume_handle`, `EnvPolicy`, `binaries`, `proc` (Windows `JobObject`, `classify_orphan_descendants`, `reap_orphan_descendants`), `localipc`, `pathsformats`, and `securefile` are on product paths. `project_session_update`, `adapter_clock`, and `path_map` have no product caller. |
| `vyane-config` | Resolution and opt-in `rules_manifest` are on the load/CLI path. `init_template`, `profile_writer`, and `profile_activation` (except `is_official_claude_login_profile`) are on `vyane init` and `vyane profile`. `security`, `policy`, and `caller_exclusion` are reached through the opt-in service functions above. |
| `vyane-provider` | The registry, `endpoint_identity`, and `transport_capability` (`adapter_can_handle_chat_transport`) are wired into `vyane-service::AssemblerFactory`. |
| `vyane-protocol` | OpenAI Chat, OpenAI Responses, and Anthropic Messages clients (with 60s-capped `Retry-After` handling) are used by direct HTTP dispatch. `McpHttpClient` and `AcpMcpBridge` are wired into opt-in `vyane acp` (`VYANE_ACP_MCP_HTTP`). `GeminiClient` is compiled and tested in this crate with no `AssemblerFactory` caller yet. |
| `vyane-harness` | Claude Code and Codex CLI on the default assembler; six explicit adapters behind `--allow-explicit-harness`. Claude, Codex, Cursor, and Grok Build stream reasoning and bounded tool results. All seven named CLI adapters prepend bounded `AGENTS.md` instructions (`AgyHarness` and `GenericCliHarness` do not). Native command tools and the read-only bubblewrap view are Linux-only. |
| `vyane-kernel` | Dispatch, broadcast, capability admission, explicit `validate_explicit_native_resume`, and the opt-in retry/supervision loop. `WarmSessionManager` and `decide_warm_session_idle` are wired into opt-in `vyane acp` (`VYANE_ACP_WARM_IDLE`). `collab::RoundRecord` has no frontend. |
| `vyane-ledger` | The JSONL run ledger (sibling `.{file}.vyane-lock` shared with `history_archive`), event log (LRU handle reuse with inode/file-index checks), `pricing_source` (`vyane history --provenance`), and `FsSessionStore` are on the CLI path. `audit` (sibling lock) and `directory_lock` are opt-in on `dispatch_with_options`. `attachments` has no product caller. |
| `vyane-router` | `route_task` is on `route` and automatic dispatch. `dag` (`topological_layers`) and `decompose` are called by `vyane-workflow::workflow_plan_from_decomposition`. |
| `vyane-workflow` | The CLI and the daemon supervisor (with 4 MiB render budget enforcement and per-step `on_error` render-failure settlement), plus the library `workflow_plan_from_decomposition` compiler. |
| `vyane-goal` | The CLI and the daemon supervisor. Windows `cmd:` verification and satisfied `cmd:` evidence re-runs use `popen_contained` with pinned-workdir validation. |
| `vyane-task` | Detached `vyane task` records. Windows `vyane task cancel` checks a birth fingerprint on the durable path, or start time on the legacy status path, then calls `signal_group`. Off Unix that call does not terminate the worker, and it does not use `kill_exact_process_by_fingerprint`. |
| `vyane-agent` | Durable AgentRun store. The resident host that executes it is compiled only for Linux. |
| `vyane-message` | Local message rows. `vyane a2a` is that same-machine inbox, not HTTP A2A. |
| `vyane-broker` | `resident_broker` runs inside `vyane daemon` on every host, including Windows. `WakeEnvelope`, `WakePolicy`, `WakeConsumer`, `WakeDeliveryAdapter`, and `WebhookWakeSink` are opt-in broker pipeline components not registered by `resident_broker_default`. |
| `vyane-quota` | `quota fee` and `quota equiv` read a caller-supplied file. `quota-snapshot` prints a freshness view. `QuotaSnapshotRunner::{refresh, refresh_enriched}` wire `refresh_failures`, `subscription_fee`, and `quota_equiv` for Rust callers; those methods are not on the CLI commands. |
| `vyane-service` | Load, plan, dispatch, `with_rules_manifest`, the explicit factory with `endpoint_identity` and `check_target_capability` guards, the daemon broker, and the opt-in security, policy, exclusion, lock, and audit methods. |
| `vyane-mcp` | Stdio and opt-in loopback HTTP/1.1 (`McpHttpServer`) transports. The CLI server (`vyane mcp` / `vyane mcp --http`) enables the three workflow-control tools (13 total); `VyaneMcpServer::new` / `run_http` exposes 10. |

## Coding-agent integration

At this source baseline, the Rust adapters launch CLI subprocesses:

- [CodexCliHarness](../crates/vyane-harness/src/codex_cli.rs) invokes Codex CLI execution and resume commands (supporting `--resume`, reasoning/tool-result streaming, and bounded `AGENTS.md` preambles). It is not a Codex App Server JSON-RPC client.
- [ClaudeCodeHarness](../crates/vyane-harness/src/claude_code.rs) invokes Claude Code print and stream-json modes (supporting `--resume`, reasoning/tool-result streaming, and bounded `AGENTS.md` preambles). It is not a direct Claude Agent SDK integration.
- Vyane's [native turn driver](../crates/vyane-harness/src/native/turn_driver.rs) is its own bounded model and tool loop. The Linux daemon can run a fresh sessionless native lane through `FreshNativeAgentOperation`. That lane is not a vendor Agent SDK, and it does not resume a native session.

`GrokBuildHarness` and `CursorCliHarness` are explicit-only (`--allow-explicit-harness`), support `stream-json` streaming and explicit `--resume`, and share the bounded `AGENTS.md` preamble with `opencode`, `kimi-code`, and `codebuddy`. On Windows, `GrokBuildHarness` `Write` and `Full` store the prompt in a private temporary file outside every git work tree and pass `--always-approve`; `ReadOnly` is refused before spawn on every host (so `GrokBuildHarness` cannot run through `vyane dispatch` while `dispatch` enforces read-only or pinned workdirs).

CLI fixture tests do not certify all upstream CLI versions, models, or provider combinations. Real vendor CLI smoke tests are separate and ignored by default. The README demo uses local scripted HTTP responses. This documentation update claims no new live-provider or live-harness acceptance.

## Relationship to Python Vyane

This repository is the public Rust implementation of capabilities from the original private Python Vyane system. It is not a drop-in replacement: Python commands, configuration, stored sessions, workflows, and operational integrations must be checked individually before migration. Do not point both implementations at the same state directory without a documented migration path.

The [public capability matrix](parity/ORIGINAL-VYANE-PARITY.md) still records its 2026-07-13 census, including the edits that file already names: 53 capabilities, 7 implemented, 25 partial, 10 missing, 9 deliberately different or awaiting a decision, and 2 planned. This status page does not recompute that census against `c9c346b`. The [sanitized manifest](parity/fixtures/v1/manifest.json) contains 44 cases in 5 suites: 30 `normalized_exact` rows and 14 `open_difference` rows. These are bounded behavior checks, not a whole-system parity percentage. Recompute the public Rust evidence with:

```sh
python3 .github/scripts/parity-report.py --format markdown
```

This runs Rust fixture checks and validates the stored sanitized attestation. It does not run the private reference implementation. Public contributors do not need access to private source. See the [roadmap](ROADMAP.md) for open work and the [changelog](CHANGELOG.md) for changes in the public repository.

