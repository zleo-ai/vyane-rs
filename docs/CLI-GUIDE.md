# CLI and service guide

Detailed examples extracted from the README. Start with the [quickstart](../README.md#quickstart).
Commands here assume the Rust `vyane` binary is on your PATH; if Python Vyane is
also installed, use the explicit Rust binary path from the quickstart.

## Protocol entry points

Vyane supports three front-ends that share the `vyane-service` layer. Each
exposes a different subset of operations; they are not interchangeable:

| protocol | command | use case |
|----------|---------|----------|
| **CLI** | `vyane dispatch --target prod "task"` | interactive / scripted one-shot runs |
| **REST API** | `vyane serve --addr 127.0.0.1:9721` | programmatic access from any HTTP client |
| **MCP** | `vyane mcp` (or `vyane mcp --http 127.0.0.1:8765`) | let other agents (Claude, Codex, …) call vyane as a tool over stdio or loopback HTTP |

The production CLI MCP surface contains thirteen tools: dispatch, broadcast,
history, sessions, session inspect, `vyane_route`, `vyane_check`,
`vyane_workflow_plan`, `vyane_feedback`, `vyane_outcomes`, and authenticated
durable workflow submit/status/cancel. The library's base server contains ten
tools; only submit/status/cancel require an injected control port.
Generic success payloads have a 1 MiB cap;
the two new diagnostics use stricter, smaller bounds. `vyane_route` is a
Rust-side deterministic preview extension, not a same-name parity claim
against the fixed reference baseline. `vyane_check` performs static
configuration analysis only; it does not probe a network endpoint, spawn a
harness, or validate a live credential. Every success result shares the generic
output ceiling, but the legacy execution tools do not yet have the diagnostics'
uniform field-level input budgets. If execution completed but detail exceeded
the ceiling, dispatch/broadcast returns bounded run receipts with
`operation_status="completed"` and `detail_omitted=true`; callers must not retry
those receipts as though execution failed.

Workflow submission callers provide a canonical UUIDv7 plus a bounded self-contained
source bundle. The MCP layer cannot provide owner, controller, token, or an
execution path. The CLI freezes its own startup directory and re-authenticates
the exact resident daemon for every workflow operation. Responses contain only
the caller id, lifecycle state, and a closed failure code. Explicit step
workdirs and sandboxes above read-only are rejected before daemon contact. This is durable
workflow control, not general task, board, collaboration, or multi-principal
MCP parity.

## Machine-readable dispatch events

`vyane dispatch ... --events ndjson` prints one JSON event per stdout line
(start, text and reasoning deltas, tool use, usage, then one result or error),
so another program can run `vyane` as a child process and show progress live.
The schema and ordering rules are in [DISPATCH-EVENTS.md](DISPATCH-EVENTS.md).

## Loopback HTTP MCP transport

By default, `vyane mcp` serves JSON-RPC 2.0 over stdio. Pass `--http <ADDR>` to
opt into the loopback HTTP/1.1 listener on `127.0.0.1:<port>` or
`[::1]:<port>` (port `0` binds an ephemeral loopback port and prints the bound
endpoint URL on stderr):

```sh
vyane mcp --http 127.0.0.1:8765
VYANE_MCP_TOKEN="..." vyane mcp --http 127.0.0.1:8765 --bearer-env VYANE_MCP_TOKEN
```

Non-loopback bind addresses fail closed before opening a socket. Every request
must carry exactly one `Host` header whose host is `localhost`, `127.0.0.1`, or
`[::1]` (ASCII case-insensitive, optional port 1–65535); a missing or repeated
`Host` returns `400` and any other host returns `403`. Browser cross-origin
requests are rejected with `403`, request bodies above 200,000 bytes return
`413`, and `--bearer-env <ENV_NAME>` reads the required Bearer token from the
named environment variable (compared in constant time; raw tokens are never
accepted on the command line or printed in logs). Pass `--http-path <PATH>` to
override the default `/mcp` endpoint path.

## Opt-in rules manifest

`vyane dispatch`, `vyane broadcast`, and `vyane serve` accept an optional
`--rules-manifest <PATH>` flag (or `VYANE_RULES_MANIFEST` environment variable)
to load a schema-v1 declarative rules manifest and prepend matching prefix
sections to each task's system prompt. Omit both (or leave
`VYANE_RULES_MANIFEST` empty) to read nothing and keep existing behavior
unchanged. Missing, malformed, or unsafe manifests fail closed with exit code 2
before dispatching or binding a port. Pass `--rules-target <TARGET>` to select
rules for an explicit target label (otherwise `dispatch` uses the resolved
target and `broadcast`/`serve` use `default`).

```sh
vyane dispatch --target review --rules-manifest ./rules.yaml "check this diff"
vyane broadcast --targets review,fast --rules-manifest ./rules.yaml --rules-target worker "compare options"
vyane serve --addr 127.0.0.1:9721 --rules-manifest ./rules.yaml --rules-target worker
```

## Compare broadcast results

```sh
vyane broadcast --targets fast,careful --compare "Explain the tradeoffs"
vyane broadcast --targets fast,careful --compare --json "Explain the tradeoffs"
```

`--compare` computes local statistics after the normal broadcast completes.
Only successful, nonblank text results participate. The ordinary table is
followed by character and word counts, top and unique terms, pairwise vocabulary
overlap, and a speed ranking. It makes no extra model calls. This is a lexical
comparison and does not judge factual accuracy or semantic agreement.

Without the flag, JSON stays the existing array. With the flag, JSON contains
`results` (the unchanged array) and `comparison`. Each participating result keeps
its zero-based input `index`, so duplicate target names remain distinct. Fewer
than two participating results sets `comparable=false` with a `reason`; it does
not turn a failed broadcast into success. Existing exit codes still apply.

Character counts use Unicode scalar values. Words are lowercase ASCII
alphanumeric runs; top terms break frequency ties by first occurrence, while
unique terms sort by descending length then lexical order. Both term lists are
limited to ten entries. Pairwise similarity is Jaccard vocabulary overlap,
rounded to three decimals; the average uses the unrounded scored pairs. A pair
with an empty ASCII token set has `similarity=null`, including text entirely in
scripts that produce no ASCII tokens. Such pairs do not contribute to the
average. Missing or reversed recorded timestamps are excluded from speed
rankings. Comparison accepts at most 64 input targets and rejects a larger
request before dispatching any target.

## Local MCP stdio smoke

`vyane mcp-smoke` starts this binary's `mcp` subcommand on stdio and checks it
with a real MCP client. The client sends `initialize` and `tools/list`. It does
not call a tool, so it does not dispatch, broadcast, or write the run ledger.
There is no HTTP or SSE transport.

```sh
vyane mcp-smoke
vyane mcp-smoke --json --tool-limit 2 --timeout 10
```

`--timeout` is the client read timeout in seconds. The default is 10.
`--tool-limit` is how many tool names to keep after sorting them. The default
is 13. A limit of zero or less keeps an empty `tools` list; `tool_count` is
still the number of names the server advertised. `--json` prints one JSON
object for scripts.

On success the object has `status` `"success"`, `transport` `"stdio"`,
`tool_count`, `tools`, and `elapsed_ms`. `tools` is a prefix of the sorted
names the live server advertised. `elapsed_ms` is the measured handshake time.
With `--tool-limit 2` the shape is:

```json
{
  "status": "success",
  "transport": "stdio",
  "tool_count": 13,
  "tools": [
    "vyane_broadcast",
    "vyane_check"
  ],
  "elapsed_ms": 40
}
```

`elapsed_ms` varies from run to run. Without `--json` the same result prints:

```text
MCP stdio smoke OK: 13 tool(s), 40ms
  vyane_broadcast, vyane_check
```

The second line is omitted when `tools` is empty.

On failure the object has `status` `"error"`, `transport` `"stdio"`,
`error_type` (the error's type name), and `error` (the error text). `--json`
prints that object. Otherwise the command prints
`MCP stdio smoke failed: {error_type}: {error}`. The process exits 1.

The server is given a temporary config file and a temporary `VYANE_DATA_DIR`.
The command does not open the default home data directory, a project config, or
a `--config` path passed to `mcp-smoke`. The child environment is a copy of the
parent environment. `PYTHONUNBUFFERED` defaults to `1` and `VYANE_LOG_LEVEL`
defaults to `WARNING` when those variables are unset. The child working
directory is the caller's current directory.

## Agent Client Protocol canned stub

`vyane acp` is a newline-delimited [Agent Client Protocol](https://agentclientprotocol.com)
agent on stdin and stdout. `--stub` is optional. With or without it, the
command serves the canned stub. It answers `initialize` and keeps `session/new`
in memory. `session/prompt` then streams one canned turn, in this order:

1. a `plan` whose entries are "Receive the prompt" (`completed`), "Stream a
   canned echo turn" (`in_progress`), and "Return a stopReason" (`pending`),
   each at priority `medium`
2. four `agent_message_chunk` text frames: `Vyane ACP M1 stub agent — `,
   `this is a canned turn (no model was dispatched). `, `You said: `, and the
   prompt text
3. a demo `tool_call` named `stub.echo` (`toolCallId` `tc-stub-echo`, kind
   `other`, status `in_progress`) whose `rawInput.prompt` is the prompt text
   truncated to 200 characters, then a `tool_call_update` that marks it
   `completed` with the text `stub tool ok`

Text blocks in the prompt are concatenated, then leading and trailing
whitespace is removed. An empty prompt is echoed as `(empty prompt)`. Resource
and resource-link blocks are accepted and not opened. Image, audio, and other
blocks are rejected. The turn then returns `stopReason` `end_turn`.

`session/cancel` for that session during the turn stops it. The same prompt
returns `stopReason` `cancelled`, and frames that have not been sent yet are
omitted. Closing stdin exits 0.

This shell is separate from the service layer used by the CLI, REST, and MCP
entry points. By default (with all `VYANE_ACP_*` environment variables unset),
`initialize` advertises empty `sessionCapabilities` and
`mcpCapabilities: {http:false, sse:false}`, `session/load`, `session/resume`,
`session/fork`, and `session/set_config_option` return method-not-found, and
`session/new` accepts any JSON `mcpServers` array without dialing. Opt-in
environment gates remain off by default:

- `VYANE_ACP_PERMISSION=ask` (bounded by `VYANE_ACP_PERMISSION_TIMEOUT_MS`)
  sends `session/request_permission` before the demo tool call and fails closed
  on reject, cancel, timeout, error, or malformed replies.
- `VYANE_ACP_MCP_HTTP=1` (`true`/`yes`) advertises `mcpCapabilities.http: true`,
  validates `session/new` `mcpServers` as loopback HTTP via `AcpMcpBridge`, and
  dials them.
- `VYANE_ACP_WARM_IDLE=<positive ms>` keeps one warm child per session through
  `WarmSessionManager` (applying `Keep`, `HoldForTool`, and `Recycle`, and
  assigning a Windows `JobObject` on Windows).
- `VYANE_ACP_JOB=0` stops only the direct child on cancel instead of closing
  the job tree through `reap_orphan_descendants`.
- `VYANE_ACP_CONFIG=1` (`true`/`yes`) accepts `session/set_config_option` for
  `model`, `thought_level`, and `mode`.

Even with those opt-in gates enabled, `vyane acp` does not load Vyane
configuration, read provider credentials, dispatch a target, call a model, or
create a ledger, session store, or other state database. A global `--config`
path is left unopened. `loadSession` is false. `vyane mcp` remains the tool
server.

## Static configuration JSON

`vyane check --json` exposes the same static `ConfigCheckReport` as MCP
`vyane_check`. It uses the normal user/project or explicit `--config PATH`
layers, sibling secrets files, and managed permission ceilings. It reads
configuration locally, never probes a provider or live credential, launches a
harness, contacts the daemon, or opens runtime storage. Plain `vyane check`
keeps its existing human-readable output and local harness checks.

The successful stdout document contains `status` (`valid` or `partial`),
`scope="static_config_only"`, provider/profile counts and summaries, effective
permission ceilings, and closed issue codes with fixed messages. Configured
provider IDs and profile names are included; keep secrets out of these labels.
Paths, endpoint URLs, model names, environment-variable names, credential
values, and raw source errors are omitted. Permission summaries describe
ceilings, not execution grants. Credential presence does not prove validity.

Both valid and partial reports exit **0**: inspect `status` and `issues` to
decide readiness. Loading or diagnostic failures exit **2** and emit only
`{"error":{"code":"config_invalid","message":"vyane configuration is invalid"}}`
on stdout. Diagnostic limit failures instead use `budget_exceeded` and
`diagnostic safety limit exceeded`; invalid diagnostic inputs use
`invalid_input` and `request contains an invalid argument`. These errors have
no raw config text or paths. Clap argument errors retain the normal stderr
help/exit-2 behavior, before the JSON operation starts.

The existing diagnostic input budgets apply, including at most 256 total
provider/profile rows; a successful JSON document is capped at 256 KiB
(excluding the trailing newline). Oversized diagnostics fail rather than
returning a truncated report. Repeating the command with unchanged loaded
configuration and environment produces the same report; no retry causes an
execution. This adds a CLI consumer of existing Rust diagnostics and does not
claim full configuration-lifecycle or cross-implementation parity.

## Static workflow plans over MCP

`vyane_workflow_plan` accepts a required nonempty `workflow_toml` string and
optional `prompt_files` (default `[]`), each containing exactly `path` and
`content`. Every declared prompt file must be supplied in memory; host files
are never consulted. Extra, missing, duplicate, noncanonical or absolute prompt
paths fail validation. Unknown fields, including `vars`, `caller_id`, `owner`,
`execution_cwd` and credentials, are rejected.

The existing source budgets apply: 1 MiB TOML, 128 prompt entries, 4 MiB per
prompt, 4,096 bytes per canonical relative path, and 16 MiB total UTF-8 source
bytes including paths. Source materialization also rejects more than 4,096
steps or 16 MiB of expanded prompt content before repeated-reference hashing or
allocation. Existing step-id, per-step list and global dependency/target/route
limits are also checked before diagnostics can repeat metadata; compiled plans
retain their existing total-content checks.
Runtime checks enforce byte limits; JSON Schema string
length hints alone do not enforce the UTF-8 byte budget.

```json
{
  "workflow_toml": "[workflow]\nname='preview'\n[[step]]\nid='one'\ntarget='unconfigured'\nprompt='Inspect {{vars.topic}}'"
}
```

The successful JSON text payload is the same `WorkflowPlan` schema v1 exported
by `workflow plan --json`: materialized DAG, unresolved targets, unrendered
templates, requested capabilities, and deterministic source/plan checksums.
It includes caller-supplied prompts, system text and workdirs, so it is **not a
redacted view**. Workdirs and requested sandboxes are represented without
granting permission or establishing execution readiness. The checksum is a
drift check, not authentication or authorization.

This tool performs bounded synchronous compilation only: no target resolution,
template rendering, daemon contact, model call, run/journal creation or separate
background task. Repeating the same sources produces the same plan. There is
no execution to retry or cancel. The MCP server retains its existing startup
configuration requirements and local scope; this tool adds no principal or
owner authority and accesses no stored workflow.

Errors use the existing successful MCP-result envelope with `status="error"`:
`invalid_argument` for invalid sources or schema, and `limit_exceeded` if the
serialized plan exceeds 1 MiB. Error messages are fixed and never include raw
parse errors or input text. An oversized plan is not truncated or executed;
reduce the sources to retrieve it through MCP. Existing tools and plan schema
remain compatible; clients enumerating tools now see one additional tool.

## Local A2A inbox

The CLI exposes the transactional message store as a same-machine durable
inbox:

```sh
vyane a2a send reviewer --from builder --kind review "ready for review" --json
vyane a2a inbox reviewer --json
vyane a2a read reviewer <message-id> --json
```

`inbox` is non-mutating. `read` requires the recipient mailbox as well as the
message id, then uses the existing fenced claim → delivered → acknowledged
state machine. It writes and flushes the full response before acknowledging;
write failure remains reclaimable, while a crash after flush can produce a
duplicate instead of message loss. Its JSON payload is therefore a pre-ack
`delivered` snapshot; exit status zero confirms the subsequent acknowledgement.
`--delay-seconds`, `--include-future`, `--include-read`,
`--limit`, `--owner` (alias `--owner-user-id`), and `--db` provide explicit
local control. The default database is the standard `messages.sqlite3` below
the Vyane data directory.

This CLI is not an A2A HTTP implementation: it has no remote send/get/cancel,
SSE, push, or Channels adapter. (An authenticated HTTP A2A library transport —
`vyane-protocol::a2a_http`, covering `/.well-known/agent.json` Agent Card
discovery, `tasks/send`, `tasks/get`, `tasks/cancel`, and a loopback HTTP/1.1
helper with mandatory loopback `Host` validation, while streaming and push
remain planned — exists separately for Rust callers and is not wired into
`vyane a2a`.) `--owner` and `--from` are supplied by the caller: the former is
a logical storage scope and the latter is only a sender label, not authenticated
principal authority or identity. Do not expose this CLI directly as a hostile
multi-user service. See [WP-59](plan/WP-59.md) for the exact boundary.

## Local presence table

Same-machine sessions can check in, send a heartbeat, leave, and list who is
online. The table is one JSON file. It is not the A2A SQLite mailbox, and the
two are not stored together.

```sh
vyane presence checkin --session s1 --label one --card any-card-id --status editing
vyane presence heartbeat --session s1
vyane presence list
vyane presence leave --session s1
```

A card id is stored as an opaque string. The table keeps session metadata
only: session id, label, repo, card, a one-line status, harness name, and
timestamps. It does not accept prompts or tool outputs.

`list` prints `no online peers` only after a successful read of an empty
online window. A corrupt or unreadable table exits non-zero and does not print
that line. The file lock wait is fixed at 200 milliseconds and returns
`store_busy` instead of waiting indefinitely.

The native harness calls the same library in-process
(`vyane_harness::native::NativePresence`). That path does not spawn a second
process and does not change Claude Code or Codex settings.

The default file is `$XDG_CONFIG_HOME/vyane/agent-presence.json`, or the
platform config directory when `XDG_CONFIG_HOME` is unset. Override it with
`--path` or `VYANE_AGENT_PRESENCE_PATH`.

## Waiting list

`vyane waiting` assembles a read-only list from stores that already exist:

```sh
vyane waiting --goal-db goals.sqlite --kernel-db kernel.sqlite
vyane waiting --goal-db goals.sqlite --kernel-db kernel.sqlite --json
vyane waiting --kernel-db kernel.sqlite --without projections
```

The three sources are pending kernel approvals (`approvals`), kernel
deliveries in the `approval_required` phase (`tasks`), and in-progress goal
projections whose next action is `decide_approval` or `manual_decision`
(`projections`). Omit `--kernel-db` to leave both kernel sources turned off.
`--without approvals|tasks|projections` turns off one source and can be
repeated. The goal database defaults to the goal file under the Vyane data
directory.

The command opens those files read-only. It does not create, migrate, or
update them. If one source is missing or cannot be read, its status is
`unavailable` and the reason names the condition (`not_found`,
`unsupported_schema`, or `read_failed`). The other sources are still printed,
so a failed read does not blank the list. JSON uses schema `waiting-list.v1`.

This is not an HTTP waiting inbox. It does not mutate a board, send a
notification, read a secret, or snooze an item.

## Work leases and interval schedules

`vyane task lease` and `vyane task schedule` store control metadata in a
dispatch database. The default file is `dispatch.db` under the Vyane data
directory (`VYANE_DATA_DIR`, or the platform data directory). `--db` selects
another file. These commands do not open the detached-run database
`tasks.sqlite3`.

```sh
vyane task lease claim job --holder worker-a --ttl-secs 30 --json
vyane task lease heartbeat job --holder worker-a --epoch 1 --ttl-secs 30 --json
vyane task lease handoff job --from worker-a --epoch 1 --to worker-b \
  --summary "step 3 done" --ttl-secs 60 --json
vyane task lease release job --holder worker-b --epoch 2 --json
vyane task lease expire --json

vyane task schedule add tick --interval-secs 60 --json
vyane task schedule list --json
vyane task schedule due --json
vyane task schedule trigger tick --revision 0 --json
vyane task schedule finish tick --json
```

A live lease is renewed only by its current holder. Heartbeat, handoff, and
release require that holder's current epoch, so an older claim cannot extend
or move the lease. `expire` clears leases whose expiry is at or before the
clock. `schedule add` rejects a zero or negative interval. `schedule due`
lists enabled schedules that are due and still under their concurrency limit.
`schedule trigger` counts one run and skips missed intervals. With the default
concurrency of one, the schedule is not due again until `schedule finish`.

`--now` and `--first-due` are RFC3339 timestamps. `--owner` selects a storage
scope and is not an authentication check. `--json` prints one JSON object on
success or error. A handoff summary is a short note: the store redacts
secret-like tokens and rejects key material. Do not put a prompt or a
credential in the summary. Store errors exit 2.

## Local goals

The CLI exposes an owner-scoped goal lifecycle over one SQLite source of truth:

```sh
vyane goal create --title "Ship a release" \
  --acceptance 'test-passes:cmd:cargo test --workspace' --json
vyane goal next --auto-start --json
vyane goal progress <goal-id> --stage implementation --detail "tests added" --json
vyane goal verify <goal-id> --workdir . --json
vyane goal claim <goal-id> --worker pursuer --json
vyane goal pursue <goal-id> --worker pursuer --target builder --workdir . --sandbox write --json
vyane goal continuity-next <goal-id> --json
vyane goal done <goal-id> --summary "all checks passed" --json
```

`create/get/list/next/start/claim/progress/verify/pursue/pause/resume/done/fail/cancel` share stable
JSON success/error envelopes. Every mutation updates the current query snapshot
and appends an immutable revision event in the same transaction. Queue selection
orders priority ascending, then creation time ascending. The default database is
`goals.sqlite3` below the Vyane data directory; `--db` selects another local
file. `--owner` (alias `--owner-user-id`) is a caller-selected storage scope,
not authenticated authority. Foreign and absent ids are intentionally
indistinguishable at the store boundary.

Acceptance `KIND:TARGET` values remain persisted descriptors. `goal verify`
executes only explicit local `cmd:` checks under a canonical workdir, scrubbed
environment, bounded output/time and Unix process-group cleanup, then persists
passing criteria through the existing lease-fenced mutation. The goal must be
`in_progress`; an active lease requires the matching `--worker`. It does not
auto-complete or pursue goals, invoke network/board adapters, coordinate quota
handoff, or expose a goal REST/MCP service. See [WP-60](plan/WP-60.md) and
[WP-68](plan/WP-68.md) and [WP-69](plan/WP-69.md). Each verification
attempt is retained as a private, immutable, digest-checked artifact and is
returned by `goal get --json`; it is evidence, not completion authority.

`goal pursue` is the explicit bounded outer loop: verify, dispatch one fresh
sessionless segment through the ordinary target/failover kernel, then reverify.
It requires and renews the exact active worker lease. A schema-v4 checkpoint
atomically preserves lifetime segment/failure counters, runtime/workdir identity,
and the last run and verification ids with each progress event. After pause and
database restart, an explicitly resumed goal can be claimed by a new worker and
continues from that checkpoint; stale revisions, workers and lease generations
fail closed. Only the pursuer may
complete after all criteria pass. Missing/manual criteria,
budgets, cancellation and repeated failures pause; external lifecycle changes stop. The
manual command does not auto-start a goal, resume a runtime-native session, or
perform quota/approval handoff. The resident daemon can separately opt in to the
same pursuer as described below.
The production CLI currently accepts only the `local` single-user owner so goal
and dispatch ledger authority cannot silently diverge.
See [WP-70](plan/WP-70.md), [WP-71](plan/WP-71.md),
[WP-72](plan/WP-72.md), and [WP-73](plan/WP-73.md).

`goal continuity-next` is a read-only operator projection over the exact current
goal revision, quota boundary, handoff steps, and durable approval evidence. It
returns one closed action such as queue, decide, execute, record a signal, wait,
resolve a blocked execution, or continuity complete. It never performs that
action and never invents required workdir, decision, or signal evidence. See
[WP-79](plan/WP-79.md).

The REST assembler explicitly opts into the goal read component and exposes the
same projection as `GET /v1/goals/{id}/continuity-next` on the
bearer-authenticated loopback server. That REST instance of `GoalReadService`
freezes the `local` owner at construction, observes the goal and its approval
evidence in one read transaction, and returns only an allowlisted redacted DTO. A request cannot
select an owner. The component has no goal list/get, MCP, queue, decision,
execution, signal or runner surface and cannot complete a goal. The bearer is
not a distinct principal and does not provide hostile multi-user or same-UID
isolation. This fresh continuity view is also not runtime-native session
resume. See [WP-80](plan/WP-80.md).

`GoalObservationIngress` is a separate opt-in mutation component. It freezes an
authority-supplied owner, binds a trusted non-secret watcher identity as the
signal source, and accepts only typed quota-reset or sequenced review-check
observations for an exact current quota/primary-target boundary. The one-shot
`GoalObservationRunner` bounds watcher count, concurrency, timeout and batch
size, isolates failures, and applies accepted batches in deterministic watcher
order. It has no HTTP/MCP/CLI endpoint, concrete connector, periodic loop,
approval or execution authority; it cannot complete a goal. See
[WP-81](plan/WP-81.md).

`GoalContinuityRunner` consumes that closed next-action view for a bounded goal
set. Read, queue and execute credentials are authenticated through separate
purpose policies and must resolve to one owner. Each port retains that same
opaque owner context, and assembly rejects a mismatched binding. Queue and
approved-execution ports receive only the exact goal revision, quota boundary,
step and approval fence; there is no decision port, raw dispatch input, retry or periodic loop.
The crate supplies no concrete queue/execution adapter, so assembly remains
explicit. See [WP-82](plan/WP-82.md).

## Clean local ledger and feedback

`vyane clean` deletes only the live run ledger and the feedback file in the
Vyane data directory (`VYANE_DATA_DIR`, or the platform data directory when
that variable is unset). It does not delete `history-archive/`.

```sh
vyane clean --dry-run
vyane clean history --yes
vyane clean feedback --yes
vyane clean all --yes
```

`what` is `all` (the default), `history`, or `feedback`. `history` removes
`ledger.jsonl` and a sibling temporary rotate file whose name ends in
`.rotate` and belongs to that ledger (for example `ledger.jsonl.rotate`).
`feedback` removes `feedback.jsonl` only. `all` is those two. `audit`,
`status`, and `benchmark` are rejected.

`--dry-run` prints what would be removed and deletes nothing. Without
`--dry-run`, pass `--yes`. If both are omitted, the command exits 2 and
leaves every file in place.

`sessions/`, `workflows/`, `worktrees/`, and the goal, task, agent, and
message SQLite files are not clean targets. A directory is never removed,
including a `history-archive/` directory that was created by hand.

## REST API

`vyane serve` exposes a JSON HTTP API with streaming (SSE) and async task
support:

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/v1/health` | health check |
| `POST` | `/v1/dispatch` | dispatch a task (synchronous, blocks until done) |
| `POST` | `/v1/dispatch/stream` | dispatch with SSE streaming (deltas as they arrive) |
| `POST` | `/v1/broadcast` | fan out to multiple targets concurrently |
| `POST` | `/v1/tasks` | submit async dispatch, returns task id immediately |
| `GET` | `/v1/tasks` | list durable REST task metadata |
| `GET` | `/v1/tasks/:id` | get one task's durable status and ledger link |
| `GET` | `/v1/tasks/:id/output` | read a successful task's separate mode-0600 output artifact |
| `POST` | `/v1/tasks/:id/cancel` | cancel a running task |
| `GET` | `/v1/runs` | query the run ledger (filter by status/provider/start time) |
| `POST` | `/v1/runs/:run_id/feedback` | rate one of your runs from 1 to 5 (`201` + rating view) |
| `GET` | `/v1/feedback` | list your ratings, most recent first (`run_id`, `limit`) |
| `GET` | `/v1/outcomes` | grouped outcome statistics (`group_by`, provider/status/time filters) |
| `GET` | `/v1/sessions` | list saved sessions |
| `GET` | `/v1/sessions/:id` | inspect one saved session |
| `POST` | `/v1/approvals` | create a single-use approval ticket (`201` + one-time `consume_token`) |
| `GET` | `/v1/approvals/:id` | read an approval ticket (never returns `consume_token` or its digest) |
| `POST` | `/v1/approvals/:id/approve` | approve a pending ticket (`409` unless pending) |
| `POST` | `/v1/approvals/:id/reject` | reject a pending ticket (`409` unless pending) |
| `POST` | `/v1/approvals/:id/consume` | consume an approved ticket with `{consume_token}` (`403`/`409`/`410`) |
| `POST` | `/v1/webhooks/:source` | opt-in HMAC-SHA256 signed webhook intake (`--webhook-secret-env NAME`) |
| `GET` | `/v1/webhooks` | opt-in Bearer-protected list of accepted webhook metadata (`--webhook-secret-env NAME`) |

### Signed webhook intake (opt-in)

Pass `--webhook-secret-env <NAME>` to `vyane serve` to enable signed webhook
intake. The shared secret (32–1024 bytes) is read from `NAME` at startup and is
never accepted as a CLI flag, logged, or echoed. Without this flag, neither
`/v1/webhooks/:source` nor `GET /v1/webhooks` is mounted.

Senders sign `"{timestamp}.{body}"` with HMAC-SHA256 and send
`X-Vyane-Timestamp` (Unix seconds) and `X-Vyane-Signature-256`
(`sha256=<lowercase hex>`). Intake sits outside the API Bearer layer so webhook
senders authenticate with the HMAC signature, while still requiring loopback
authority. Verification is constant-time and fail-closed: missing or malformed
headers or a wrong signature return `401`; deliveries outside the 300-second
clock-skew/replay window or replayed signatures return `403`; bodies above
1 MiB return `413`. Accepted deliveries are stored in memory as secret-free
metadata (up to 256 entries, 4096-entry replay cache) and listed via
Bearer-protected `GET /v1/webhooks`.

### Single-use approval tickets

`/v1/approvals` endpoints sit behind the API Bearer and loopback-authority
layers. `POST /v1/approvals` (`{action, subject?, ttl_secs?}`, default TTL 15
minutes, max 24 hours, in-memory capacity 256) returns the ticket plus a
one-time `consume_token`; the server retains only its SHA-256 digest and
compares digests in constant time on `POST /v1/approvals/:id/consume`. Wrong
tokens return `403`, non-matching lifecycle states return `409`, and expired
tickets return `410`.

`GET /v1/sessions/:id` returns one redacted `SessionView` for the local owner.
The body is `{ "session": ... }` and never includes the transcript, owner,
native runtime id, workdir, or secrets. `native_resume_available` stays false.
A missing session is `404` with `{"error":"session not found"}`. An invalid id,
query string, or request body is `400`. Unreadable or malformed storage is
`500` with `{"error":"session storage unavailable"}` and no storage detail.
Inspection does not migrate legacy files, create locks, or repair permissions.
Custom session stores must opt into read-only inspection. The same view is
available as the MCP tool `vyane_session_inspect`.

History accepts an inclusive start-time cutoff through
`vyane history --since 2026-01-01T12:00:00Z`, the REST query parameter
`since`, and the MCP `vyane_history` argument `since`. Supply an RFC 3339
timestamp with a timezone (`Z` or an explicit offset); percent-encode `+` as
`%2B` in a REST query. The cutoff compares `started_at` and combines with
provider/status filters before the record limit, retaining reverse append
order. Omit it to query all time. This reuses the run ledger; source filtering and automatic cost attribution remain open parity work.

An inclusive upper bound is available as `vyane history --until TIMESTAMP`,
REST `until`, and the MCP `vyane_history` argument `until`. It uses the same
timezone-required RFC 3339 format and compares `started_at` before pagination.
For example, `--since 2026-01-01T12:00:00Z --until 2026-01-01T12:00:00Z`
includes runs started at that exact instant. Either bound may be omitted;
`since` later than `until` is rejected. Both bounds combine with provider/status
filters and also apply to statistics.

The local CLI additionally accepts `--session SESSION` and repeatable
`--label KEY=VALUE` predicates over its existing `owner=local` records. For example,
`vyane history --session example-session --label purpose=example --stats --json`
counts every matching local run. Session ids, label keys and label values match
exactly and case-sensitively; repeated labels are ANDed, including repeated keys.
A session id and label key must be nonempty. Label values may be empty or contain
`=`. Predicates combine with provider/status/time bounds before a list limit;
statistics count all matches. The unfiltered list defaults and response shapes
remain unchanged. These predicates are local CLI only: REST/MCP do not accept
these arguments or expose the hidden session/label metadata.

A local CLI list with `--limit 0` returns no records (JSON: `[]`) without opening
local storage. Its filter arguments are still validated first. Positive limits,
list defaults and statistics retain their behavior; REST/MCP keep their existing
positive-limit validation. The JSONL SDK also returns no records for
`RunQuery.limit = Some(0)`, without reading the ledger; a reversed time window
is still rejected first.

Use `vyane history --stats --json`, `GET /v1/runs?stats=true`, or
`vyane_history` with `{"stats": true}` to count every matching ledger run.
The same provider, status and inclusive `since`/`until` filters apply. Statistics mode
rejects an explicit `limit`; the usual list defaults do not truncate counts.
The result contains `total`, `success`, `error`, `timeout`, `cancelled`, and
`by_provider` with the same five counts for each final provider. A failover run
counts once, regardless of its attempt count. Missing or empty storage returns
zero counts and an empty provider map. Statistics contain no run ids, prompts,
paths, labels or raw errors. Saved costs are summarized separately below.

The overall `duration` object derives whole-run wall-clock elapsed time from
saved `started_at` and `finished_at`: `samples` counts nonnegative spans and
`invalid` counts reversed timestamps. Each valid span is truncated to whole
milliseconds; `total_ms` sums those samples and `mean_ms` averages them, rounded
to one decimal millisecond. All run statuses contribute valid timings, and the
existing filters apply before measurement. Empty or all-invalid samples return
`null` for both values (CLI text: `n/a`); a measured zero stays `0`. An aggregate
total outside `u64` is `null`, while its sample count and mean remain available.
Provider groups retain their existing counts and success rates. The separate
`by_provider_duration` map uses the same final-provider keys and the same four
duration fields for each group. Every sample covers the whole recorded run span,
including preceding failover attempts; grouping assigns that span to the final
provider. Filters are applied first, and each mean uses its own valid sample count.
All-invalid groups remain present with null measurements; no matches produce an
empty map. CLI text adds the same duration columns to its provider table.

Each count object also includes `success_rate`: successful runs as a percentage
of all matching runs, rounded to one decimal. Error, timeout and cancelled runs
remain in the denominator. Provider groups use their own counts, and all filters
apply before computing rates. With no matching runs the overall rate is `null`
(CLI text: `n/a`); a nonempty group with no successes has a measured rate of `0.0`.

Statistics also include a `cost` object with `known`, `unknown`, `invalid`,
`known_total_usd`, and `overflowed`. It sums only existing `cost_usd` values:
finite nonnegative amounts (including explicit zero) are known; missing values
are unknown; negative or nonfinite in-memory values are invalid. The three
counts partition the matching runs. `known_total_usd` is the partial sum of
known amounts, not an estimate of missing prices or an invoice. It is `null`
when there are no known amounts or their sum exceeds finite `f64` range; the
latter sets `overflowed=true`. JSON keeps approximate floating-point amounts
without decimal rounding, and human output labels the sum as known saved cost.

Dispatch records that `cost_usd` on the run from the optional config table
`[cost.models.<model>]`. The key is the model id, not the profile name. Rates
are USD per 1,000,000 tokens. `input_per_mtok` and `output_per_mtok` are
required; `reasoning_per_mtok` and `cache_read_per_mtok` are optional. Unknown
price fields are rejected, and each rate must be a non-negative finite number.
A later config layer replaces that model's whole entry. Reasoning tokens are a
subset of output and cached tokens are a subset of input, not extra tokens. A
subset count larger than its parent is clamped to the parent. When set,
`reasoning_per_mtok` replaces the output rate for the reasoning subset, and
`cache_read_per_mtok` replaces the input rate for the cached subset; an omitted
subset rate bills those tokens at the parent rate. When the model has a rate
and the run has usage, `cost_usd` is that rate applied to the recorded usage.
A missing rate stays empty: an omitted table or an unlisted model leaves
`cost_usd` null. It is not stored as zero and is not filled from a built-in
price list. A run with no usage stays empty as well. A configured rate with
zero usage can record `0`.

```toml
[cost.models."a-capable-anthropic-model"]
input_per_mtok = 5.0
output_per_mtok = 25.0
```

The same additive object is returned by CLI, REST and MCP statistics. Owner and
request filters apply first, and each matching run contributes once regardless
of status or attempt count. Statistics do not call a model, reprice history, or
write the ledger. A run whose rate was missing stays unknown in this sum.
Existing list responses and provider groups keep their shape; this is not
per-attempt or provider billing.
The same three stats responses also include `usage`, with `input_tokens`,
`output_tokens`, `reasoning_tokens` and `cached_input_tokens` objects. Each object
has `known` and `unknown` run counts, `total_tokens` (the sum of reported values),
and `overflowed`. Missing usage, or an absent optional detail field, increments
that field's unknown count; a reported zero is known. No observations produce
`total_tokens: null`, with `overflowed: false`; a sum above `u64::MAX` produces
`null` with `overflowed: true`. Other fields and counts remain available. Totals
use exact integer accumulation; JSON consumers must retain unsigned 64-bit
integer precision rather than coercing them to floating point.

Owner and query filters apply before these aggregates, and all matching runs
contribute regardless of status or list defaults. Each saved run contributes
once, even when it contains multiple attempts. Optional detail fields are summed
independently as recorded: they are not added to input/output totals, clamped,
inferred from output length, or treated as prices. These are known partial sums,
not a claim that every attempt or upstream charge was measured. CLI text prints
the same four summaries (`n/a` for a null total). This additive stats field does
not change list responses, authentication, existing errors, or stored records;
stats still rejects an explicit limit. Clients should tolerate additional stats
fields. This usage aggregate does not backfill previously missing usage or
rewrite prices already stored on a run.

### Run ratings and outcome statistics

Rate a run you own from 1 (worst) to 5 (best), then compare targets by how
their runs went:

```sh
vyane feedback rate 0195f0c2-0000-7000-8000-000000000000 4
vyane feedback rate --last 5 --json            # your most recently recorded run
vyane feedback rate --last 2 --source auto:tests
vyane feedback list --run 0195f0c2-0000-7000-8000-000000000000 --json
vyane history --outcomes --group-by provider,model --json
vyane history --outcomes --include-auto-ratings --since 2026-01-01T00:00:00Z
```

`--source` is `human` (the default) or `auto:<rule>`, where the rule name
matches `[a-z0-9][a-z0-9_-]{0,31}`. A rating holds no comment, prompt, or copy
of the run's provider or model. Ratings are append-only in
`<data_dir>/feedback.jsonl`; a new rating for the same run and source replaces
the previous one when read. There is no edit or delete command: rate again.
`feedback list` returns `{"items": [...], "skipped_lines": N}`, where each item
has `view_schema`, `feedback_id`, `run_id`, `rating`, `source` and
`recorded_at`. `skipped_lines` counts your own unreadable or unknown-schema
lines and lines whose owner cannot be read; a line that names another owner is
never counted. An append after a torn final line starts a new line, so the new
rating stays readable. On unix the file is created owner-only (`0600`).

A run that does not exist and a run that belongs to another owner give the same
not-found error (CLI exit 1, REST `404 {"error":"run not found"}`, MCP
`not_found`). A rating outside 1–5, an invalid source, an invalid grouping, an
unknown status, `--outcomes` with `--stats`, `--limit`, `--session` or `--label`, and `since`
later than `until` are caller errors (CLI exit 2, REST `400`, MCP
`invalid_argument`). Error messages never echo the rejected source, grouping or
status. The status filter accepts `success`, `error`, `timeout` and
`cancelled` (also spelled `canceled`) on the CLI, REST and MCP alike.

`history --outcomes` groups every matching run by 1–4 distinct dimensions:
`provider`, `protocol`, `harness`, `model`, `effort`, `profile`, `status`
(default `provider,harness,model,effort`). Provider, protocol, harness and
model stay separate keys. A direct HTTP run has harness `direct`; effort and
profile come from the reserved `routing.effort` and `routing.profile` labels
and are `unknown` when a run did not record them. Each group reports the same
counts, `success_rate`, `duration`, `cost` and `usage` objects as
`history --stats`, plus `failover_count` and `failover_rate` (runs with more
than one attempt, as a one-decimal percentage), `rating_count`, and
`average_rating` (two decimals, `null` without ratings). Groups are sorted by
key. The report also carries `group_by`, `include_auto_ratings`, `total_runs`
and `feedback_skipped_lines`.

Only human ratings count by default. With `--include-auto-ratings` (REST and
MCP `include_auto_ratings=true`), a run without a human rating uses its latest
automatic rating; a human rating always wins. Ratings are joined to runs by
owner and run id, so another owner's ratings never enter your statistics.
REST `GET /v1/outcomes` and MCP `vyane_outcomes` accept `group_by` as a
comma-separated string plus `provider`, `status`, `since` and `until`; unknown
query or argument fields are rejected. The JSON matches the CLI output for the
same input.

Ratings and outcome statistics are read-only for routing: `vyane route`,
`auto` dispatch and failover never read them (ADR 0001). A feedback signal in
route scoring would be a separate, explicitly enabled feature.

### Export the run ledger

`vyane export` writes the live run ledger as CSV, JSON, or Markdown. It reads
`<data_dir>/ledger.jsonl` for the local owner (`owner` `local`) and does not
modify that file. It does not open `ledger.jsonl` when `-n 0` is requested,
and it never creates the file just to report that it is missing. It does not
read `history-archive/`. `vyane history` keeps its own output.

```sh
vyane export
vyane export --format json --hours 24 --provider openai
vyane export -f md -n 100 -o report.md
```

`--format` / `-f` is `csv` (the default), `json`, or `md`. Any other value is
a command-line error and writes nothing. `--hours` defaults to 0, which
applies no hour cutoff. A positive value keeps runs whose `started_at` is
within that many hours of the export, including a run that started exactly on
the boundary. `--provider` matches the provider id exactly; omit it, or pass
an empty value, to keep every provider. `-n` / `--limit` defaults to 1000.
Rows are newest first, and the limit applies before the report is built, so
`count` and `statistics` describe the exported rows rather than every older
match. `--output` / `-o` writes the report to that path and prints
`Exported to <path>`. Omit it to print the report on stdout. The command
refuses an output path that is the ledger file. A line that does not parse as
a run record is skipped, as it is for `vyane history`.

CSV columns are `timestamp`, `provider`, `status`, `duration_seconds`,
`task_digest`, `task_preview`, `model`, `run_id`, `input_tokens`,
`output_tokens`, and `cost_usd`. `timestamp` is that run's `started_at` in
RFC 3339 UTC. `duration_seconds` is `finished_at` minus `started_at`, in
seconds, and is empty when those timestamps are reversed. Token columns and
`cost_usd` are empty when the row did not store them; a stored zero stays
zero. Non-finite saved costs are left empty. `task_preview` is empty unless
that row stored the optional preview. New dispatches leave the preview unset,
so a default export contains the digest and not the task text. There is no
`task` column, no `source` column, and no `--source` filter: a `RunRecord`
does not store a source, and this command does not invent one.

JSON is one object with `exported_at`, `count`, `statistics`, and `entries`.
`statistics` is the same aggregate `vyane history --stats --json` would
produce for those exported rows. It is not a second pass over the rest of the
ledger and it does not estimate a missing price. Each entry uses the CSV
fields. `task_preview` is omitted when the row has none. Missing duration,
token counts, and cost are JSON `null`.

Markdown is a report titled "Vyane Report". It has a summary, a provider
table when any row was exported, a cost section when the exported rows have
saved input or output tokens or a known saved cost, and a recent-dispatch
table. That table shows at most 50 rows. A stored preview is shortened to 60
characters there; CSV and JSON keep the stored preview. The known saved cost
is labeled as such. An empty or missing ledger still produces a header-only
CSV, a JSON document with `count` 0 and `entries` `[]`, or a Markdown report
whose summary total is 0.

SSE streaming events (`POST /v1/dispatch/stream`):

```
data: {"type":"delta","text":"Here is "}

data: {"type":"tool_use","name":"Read","summary":"{\"path\":\"src/lib.rs\"}"}

data: {"type":"tool_result","name":"Read","summary":"ok","is_error":false}

data: {"type":"delta","text":"a function..."}

data: {"type":"finished","record":{...},"output":"Here is a function..."}
```

Async task lifecycle (`POST /v1/tasks` → poll `GET /v1/tasks/:id`):

```bash
# Use the exact mode-0600 token path printed by `vyane serve`. Feeding this
# header through curl config stdin keeps the bearer out of argv and the process
# environment. The token is removed after a clean shutdown.
TOKEN_FILE='<path printed by vyane serve>'
rest_auth() {
  printf 'header = "Authorization: Bearer %s"\n' "$(<"$TOKEN_FILE")"
}

# Submit
rest_auth | curl --config - -X POST http://localhost:9721/v1/tasks \
  -H 'Content-Type: application/json' \
  -d '{"task":"write tests","target":"openai/gpt-4o"}'
# → {"id":"0195...","state":"running","task_digest":"...",...}

# Poll
rest_auth | curl --config - http://localhost:9721/v1/tasks/0195...
# → {"id":"0195...","state":"succeeded","ledger_run_id":"0195...",...}

# Read the result body after success
rest_auth | curl --config - http://localhost:9721/v1/tasks/0195.../output
# → {"output":"..."}
```

Cancellation first reports the non-terminal `cancelling` state; keep polling
until the kernel records `cancelled`, `succeeded`, `failed`, `timed_out`, or
`interrupted` after process cleanup and ledger settlement. Task responses never
embed the prompt, output, or raw error; use `ledger_run_id` to correlate the
bounded task record with the run ledger.

The server rejects non-loopback bind addresses and every endpoint requires a
fresh 256-bit bearer capability published to the private `serve.token` path
printed at startup (mode `0600` inside a mode-`0700` data directory on Unix).
It also rejects non-loopback `Host`/`Origin` values and
cross-site browser requests. Run and session responses use allowlisted public
views rather than serializing internal storage records. This blocks remote
browser rebinding and other unauthenticated callers, but malicious code running
under the same OS identity can read the token; this remains a local single-user
control surface, not a hostile same-UID or multi-user boundary. On non-Unix
systems, keep `VYANE_DATA_DIR` under a platform-managed user-private directory;
Vyane does not replace the platform ACL on a caller-selected shared directory.

## Resident workflow daemon

The local-only workflow daemon is a separate control surface from `vyane serve`.
It keeps an admitted workflow running after the submitting CLI exits:

```sh
vyane daemon start                         # detached, waits for readiness
vyane daemon start --goal-auto-pursue \
  --goal-target builder --goal-workdir . --goal-sandbox write
vyane daemon status --json
vyane workflow submit workflow.toml --var env=dev
vyane workflow status <uuidv7> --json
vyane workflow cancel <uuidv7>
vyane daemon stop
```

`daemon run` keeps the same supervisor in the foreground. The listener accepts
only loopback addresses, and every endpoint — including `/health` — requires a
per-start 256-bit bearer token stored separately from the owner-only daemon
descriptor. The control API is `POST /v1/workflows`, `GET /v1/workflows/:id`,
and `POST /v1/workflows/:id/cancel`. On Linux it also exposes
`POST /v1/agent-runs`, `GET /v1/agent-runs/:id`,
`GET /v1/agent-runs/:id/output`, and `POST /v1/agent-runs/:id/cancel` for the
fresh/sessionless Process and Native lanes described in
[WP-61](plan/WP-61.md) and [WP-66](plan/WP-66.md). There is no
permissive CORS layer. This
protects against accidental browser and cross-process access, but is not a
sandbox against hostile code running as the same OS user.

The client authenticates the exact recorded daemon before reading local
workflow sources. It sends the workflow TOML plus every declared `prompt_file`
as an in-memory source bundle; the daemon never resolves those source paths on
its own filesystem. The semantic limits are 1 MiB for the TOML, 4 MiB per
prompt, 16 MiB total, 128 prompt entries, and 4,096 bytes per bundle path.
Variables are limited to 128 entries, 256 bytes per key, 1 MiB per value, and
4 MiB total. The canonical submission working directory is also carried in the
request (maximum 4,096 bytes): a missing or relative step `workdir` is resolved
from it, while an absolute step `workdir` is preserved.

The client generates a canonical UUIDv7 by default and prints it to stderr
before the request is sent. `--id <uuidv7>` reuses an id for reconciliation or
an idempotent retry: the same daemon workflow scope, normalized source, working
directory, and variables returns the existing task; any mismatch is a conflict
and never replays the earlier payload. The task id and workflow journal id are
identical. On daemon restart, abandoned daemon-owned rows are cleaned by exact
controller identity and marked `interrupted`; they are not automatically
resumed or replayed. Foreground `workflow resume` remains an explicit,
journal-oriented command.

Goal pursuit is disabled by default. `--goal-auto-pursue` requires one explicit
target and canonical workdir; sandbox and verifier/segment/invocation limits
remain bounded flags. The daemon handles one `local` goal at a time, first
adopting eligible `in_progress` work and then atomically claiming the next
queued goal. A daemon replacement can continue its still-live stable-worker
lease and WP-71 checkpoint; an expired lease is reclaimed through the normal
generation fence. Semantic pauses, terminal goals, and goals under another
live worker are never auto-resumed or stolen. Shutdown cancels the fresh
runtime effect while leaving a running checkpoint, rather than recording a
false business pause. This adds no goal HTTP API, quota/approval handoff,
runtime-native session resume, remote owner, or parallel goal scheduler.
Separately, `daemon::tick_due_schedules` provides an internal revision-guarded
hook for advancing due `SqliteDispatchStore` interval schedules while respecting
`max_concurrency`; the default daemon loop does not invoke it yet.

## Smart routing

`vyane route "task text"` previews a decision. `vyane dispatch --target auto`
executes the same decision and records the selected profile/provider/model,
tier, effort, score, intent, and tag on the ledger record. The router scores task complexity from structural signals
(changed files, dependency edges, retry count, prompt length, inferred
tags) and maps to an economy / mainline / frontier tier, then resolves
a preference based on profile `tier` and `tags` metadata:

```
vyane route "write an ADR for the system architecture" --changed-files 20
vyane route "simple task" --tier frontier
vyane dispatch "fix the parser" --target auto
vyane dispatch "review auth" --target auto --no-frontier
vyane route "fix the parser" --quota-snapshot ./quota-snapshot.json
```

`vyane route` and `vyane dispatch --target auto` read a local JSON file with
`schema_version` 1 and per-provider weekly subscription windows. When
`--quota-snapshot` is omitted, that file is
`$XDG_STATE_HOME/aios/quota-snapshot.json`, or
`~/.local/state/aios/quota-snapshot.json` when `XDG_STATE_HOME` is unset or
empty. `--quota-snapshot PATH` reads that path instead. Vyane does not
contact a provider to fill it. When the snapshot shows one subscription
running hot and another with more room, those commands leave the busy
profile out of consideration. A missing or unreadable file leaves the route
unchanged. A stale file, a schema other than 1, a probe status other than
`ok`, and an invalidation do too. While a subscription remains eligible, a
profile with no weekly window is left out, and when every known subscription
is hot only the least-hot profile stays. Provider ids `claude`, `codex`, and
`grok-build` also match snapshot providers `anthropic`, `openai-codex`, and
`xai-oauth` when the profile id has no subscription group of its own.
`dispatch` to a named target does not open the file.

`vyane quota-snapshot` prints a read-only view of that file. Pass a path to
read a chosen file instead of the default:

```sh
vyane quota-snapshot
vyane quota-snapshot ./quota-snapshot.json
```

Stdout is one JSON document, schema `quota-snapshot-read.v1`. `state` is
`fresh`, `stale`, or `missing`. A fresh snapshot has an empty `reasons` list
and includes the file's JSON object. The other reasons are `file_missing`,
`unreadable`, `schema_mismatch`, `never_succeeded`, `future_timestamp`,
`too_old`, `probe_failed`, and `invalidated`. The fresh window is 45 minutes,
and a `generated_at_ms` more than 60 seconds ahead is `future_timestamp`.
Only a regular file of at most 1 MiB is read. The command leaves the file
unchanged and leaves automatic routing unchanged: a stale or unreadable
snapshot stays visible in this view, while `vyane route` keeps the unfiltered
route.

Routing hints can also be supplied as `routing.stage`, `routing.tier`,
`routing.tags`, `routing.candidates`, and `routing.allow_frontier` labels.
Decision fields such as `routing.provider` and `routing.effort` are reserved so
callers cannot forge audit metadata. A literal profile named `auto` remains
addressable as `profile:auto`; `target:<provider>/<model>` explicitly selects a
provider/model pair when a provider id begins with the reserved `profile:`
prefix. Workflow steps may use a
deferred auto target after prompt rendering:

```toml
[[step]]
id = "review"
target = "auto"
prompt = "Review {{steps.implement.output}}"
[step.route]
stage = "review"
tags = ["security"]
allow_frontier = false
effort = "high"
```

`[step.route].effort` is a closed typed value (`low`, `medium`, `high`, or
`xhigh`) available only on a deferred single target. Route hints on an explicit
target or `fan_out` fail before dispatch instead of being ignored. Effective
effort precedence is workflow explicit effort, then the selected profile's
configured effort, then the decision tier default. The resulting canonical
`routing.effort` is applied to every failover leg and frozen for recorded,
detached, daemon-idempotent, and journal-resume execution. Invalid values are
rejected without echoing their input, and an ordinary `effort` label cannot
forge the reserved decision field. See [WP-46](plan/WP-46.md).

`WorkflowPlan` schema v1 is now the bounded, strict, filesystem-independent
execution payload shared by compile, prepare, run, and resume. It freezes the
materialized DAG, typed targets and route hints, lossless timeouts, requested
capability summary, source claim, and a canonical plan checksum. The payload is
not a safe public view, and its checksum is not authentication, provenance, or
execution authority. Plan-only continuation fails closed unless the journal has
the exact checksum; only the source-bearing compatibility API may migrate an
older journal after validating the exact source hash. See
[WP-54](plan/WP-54.md).

[WP-58](plan/WP-58.md) adds explicit exact-plan replay/fork. It reads a
terminal source journal, creates a new UUIDv7 journal, reuses only the
dependency-closed, journal-recorded all-success prefix, and executes the
remaining suffix live.
The source remains unchanged; daemon restart still never implies replay.

Inspect a workflow before execution with `vyane workflow plan workflow.toml`.
The default output lists steps, dependencies, unresolved target names, requested
sandbox levels and the plan digest. Add `--json` to export the existing schema v1
payload, including prompt text, system instructions and workdirs; it is not a
sanitized public view. Planning reads the workflow and declared prompt files,
but does not load runtime configuration, resolve targets, render templates,
call models or create a journal. Requested capabilities do not authorize
execution or establish runtime readiness.

### Worktree isolation for write steps

By default every target of a step runs in the same workdir, so a write-capable
`fan_out` lets agents overwrite each other. A step can opt into one git
worktree per target:

```toml
[[step]]
id = "impl"
fan_out = ["claude", "codex"]
sandbox = "write"
isolation = "worktree"   # "none" (default) or "worktree"
isolation_base = "HEAD"  # optional commit-ish; default HEAD
prompt = "Implement the change"
```

Before dispatch, each target gets a worktree at
`<data_dir>/worktrees/<run-id>/<step-order>-<target-index>-<attempt>` on a new
branch `vyane/wt/<run-id>/<step-order>-<target-index>-<attempt>`. The base is
resolved once per step, so every target starts from the same commit. A step
`workdir` inside the repository maps to the same subdirectory of the worktree.
The worktree is recorded in the journal as `active` before the target runs.

After the target finishes, fails, times out or is cancelled, the worktree is
settled:

- no uncommitted, untracked or ignored files, and both `HEAD` and the branch
  still at the base commit → the worktree is removed (`git worktree remove`
  without `--force`) and the branch is deleted only if it still points at the
  base commit;
- otherwise it is kept with its branch: `dirty` for files, `committed` for new
  commits (including commits made on a detached `HEAD` that only the
  worktree's `HEAD` reflog still reaches), `unknown_state` when any check
  fails;
- a removal that does not finish is reported as `cleanup_failed`.

When in doubt the worktree is kept; no check failure leads to a removal.
Settlement runs every check against the git directory recorded when the
worktree was created and keeps the tree (`unknown_state`) if its `.git` file
was changed. It never runs git inside a nested repository: a worktree whose
index holds a submodule (gitlink) is kept as `unknown_state`, and so is one
whose branch was turned into a symbolic ref; the branch is deleted with
`--no-deref`, never through a link to another branch. If preparing a
new worktree fails after `git worktree add` (for example the step `workdir`
is a file or a symlink at the base commit), the worktree and branch are
removed again; if that removal fails too, the entry is recorded as
`cleanup_failed`.
`vyane workflow run`, `resume` and `replay` print one line per isolated target,
for example `impl/claude: worktree kept: vyane/wt/<run>/0-0-0 <path> (base
1a2b3c4 → head 5d6e7f8, committed)`; `--json` carries the same data in the
journal step's `worktrees` array. A resumed run never removes a worktree left
`active` by a crash: it becomes `kept` (`unknown_state`) and the retry uses the
next attempt number and a new path. The same applies when a run stops on an
internal error, such as a failed journal write, while isolated steps are still
running: their worktrees are not settled and stay `active` until `resume`. If
the journal write that records new worktrees fails, they are settled before
the error is returned, since nothing ran in them. Merging, pushing and deleting kept
worktrees stay manual (`git worktree list`, `git worktree remove`,
`git branch -D`).

Git runs with `GIT_*` variables removed, repository hooks disabled
(`core.hooksPath=/dev/null`) and `core.fsmonitor=false`. Worktree paths are
checked to stay below `<data_dir>/worktrees`.

`isolation = "worktree"` with a read-only sandbox, an unknown `isolation`
value, `isolation_base` without worktree isolation, and an empty, oversized
(more than 256 bytes), option-like (`-…`) or control-character base are
rejected before any journal is created. Plans without isolation keep their
bytes and digest. `vyane workflow plan` shows `isolation=worktree` on such
steps. The resident daemon does not isolate: `vyane workflow submit`, the
daemon workflow API and MCP `vyane_workflow_submit` reject an isolation request
with `isolation_unsupported` before creating a task. Isolation is foreground
only, opt-in, and not available for `dispatch`, `broadcast` or AgentRuns;
Windows is not supported.

This closes the repository-local shared typed-plan prerequisite and CLI static
plan inspection/export plus MCP source-to-plan compilation, not workflow parity.
Dynamic control flow, nested
workflows, shared budgets, a compatibility frontend, changed-plan call matching,
plan import and REST plan transport, sanitized cross-implementation fixtures,
and a production-complete model-tier policy remain open.

The frontier guard is fail-closed across the selected profile and its failover
chain. Detached auto-routed jobs send a secret-free target snapshot once over a
private worker stdin pipe and refuse to start if config changes would make the
worker execute a different provider/model/protocol/harness/parameter chain.
The snapshot is not persisted. Endpoint URLs, provider-specific extra values,
and harness env-injection values are represented only by safe digests/shape
metadata; raw credentials are never copied.

## Solution-review workflow

`vyane review` runs a three-step solution-review workflow on the existing
workflow engine: implement → fan-out review → synthesize. It is not yet the
original system's structured git diff/PR review, finding-artifact, verifier,
and publication pipeline.

```
vyane review 'implement a sorting function' \
  --implementer sonnet \
  --reviewers opus,gpt \
  --synthesizer opus
```
