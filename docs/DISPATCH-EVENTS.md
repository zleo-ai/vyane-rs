# Dispatch event stream

`vyane dispatch --events ndjson` prints what happens during one run as
newline-delimited JSON: one JSON object per stdout line, flushed as soon as it
is written. It is meant for programs that start `vyane` as a child process and
show progress live, for example an editor or a desktop app.

```sh
vyane dispatch "summarize README.md" --target builder --events ndjson
```

```json
{"schema":"vyane-dispatch-events.v1","type":"start","run_id":"0195...","target":{"provider":"native","protocol":"anthropic_messages","harness":"claude-code","model":"test-model"},"transport":"cli_wrap","sandbox":"read-only","chain_length":1}
{"schema":"vyane-dispatch-events.v1","type":"text_delta","text":"reading"}
{"schema":"vyane-dispatch-events.v1","type":"tool_use","name":"Read","summary":"{\"file_path\":\"README.md\"}"}
{"schema":"vyane-dispatch-events.v1","type":"text_delta","text":"done"}
{"schema":"vyane-dispatch-events.v1","type":"usage","input_tokens":1,"output_tokens":2}
{"schema":"vyane-dispatch-events.v1","type":"result","run_id":"0195...","status":"success","target":{...},"output":"done","usage":{...},"attempts":1,"duration_ms":812,"persistence":{"ledger":{"state":"saved"},"session":{"state":"not_requested"}}}
```

`--events` cannot be combined with `--json` or `--detach`. It does not need
`--stream`: events mode streams whenever the target can, and otherwise still
prints `start` and the final event. Human notices and warnings stay on stderr.

## Envelope and versioning

Every line has:

| field | meaning |
| --- | --- |
| `schema` | `vyane-dispatch-events.v1`. Changes only when a field is removed, renamed, or changes meaning. |
| `type` | the event type below |

Consumers must ignore event types and fields they do not know. New event
types and new optional fields can appear within `v1`.

## Order

1. One `start`, as soon as the run has an id. There is no `start` when the
   invocation is rejected before a run exists.
2. Zero or more `text_delta`, `reasoning_delta`, `tool_use` and
   `tool_result` events while the target runs. These appear only on the
   streaming path (see below).
3. At most one `usage`, when the run reported token usage.
4. Exactly one terminal event: `result` when a run record exists, whatever its
   status, or `error` when no run record exists. Nothing follows it.

## Event types

### `start`

| field | meaning |
| --- | --- |
| `run_id` | run id; the same value appears in `result` and in the run ledger |
| `target` | `{provider, protocol, harness, model}` of the first target; `harness` is `null` for direct HTTP |
| `transport` | `direct_http` or `cli_wrap` |
| `sandbox` | `read-only`, `write` or `full` |
| `chain_length` | number of targets in the failover chain; `1` means no failover |
| `resume` | the native session id passed with `--resume`; absent otherwise |

### `text_delta`, `reasoning_delta`

`text` holds one fragment of the answer or of the reasoning output. Join the
`text_delta` fragments to rebuild the answer. Not every target reports
reasoning; never use `reasoning_delta` to decide whether a run is alive.

### `tool_use`

A coding harness started a tool. `name` is the tool name the harness reports
and `summary` is a short, bounded description of its input. It is for display
only.

### `tool_result`

A tool the harness started has finished. `name` matches the `tool_use`
event, `is_error` is `true` when the harness reported a failure, and `summary`
is `ok` on success or a bounded error message. The tool's output (for example
the contents of a file it read) is never copied into the event. When a Claude
Code or Codex CLI stream frame identifies a tool result only by its call id,
the parser resolves it back to the called tool name using a bounded 1024-entry
index per run (falling back to the raw id if unseen).

### `usage`

Token totals for the whole run: `input_tokens`, `output_tokens`, and when
reported `reasoning_tokens` and `cached_input_tokens`.

### `result`

| field | meaning |
| --- | --- |
| `run_id` | run id |
| `status` | run status, one of `success`, `error`, `timeout`, `cancelled` |
| `target` | the target that produced the final outcome (the last attempt) |
| `output` | final answer text; present only on success |
| `usage` | the same totals as the `usage` event, when reported |
| `cost_usd` | configured cost estimate, when rates are configured |
| `error` | failure message, when the run did not succeed |
| `attempts` | number of attempts, including failover |
| `duration_ms` | wall time of the run |
| `persistence` | whether the ledger and session writes landed, as in `--json` output |
| `native_session_id` | the harness's own session id, when it reported one; pass it to `--resume` to continue |

The process exits 0 on success, 1 when the run failed, and 3 when the run
finished but a ledger or session write failed (see `persistence`).

### `error`

| field | meaning |
| --- | --- |
| `message` | what went wrong |
| `exit_code` | the process exit status that follows: `2` for invalid input or configuration, `1` for other failures |

Argument errors found by the command-line parser itself (for example
`--events` together with `--json`) are printed by the parser on stderr with exit
status 2 and produce no event.

## Continuing a harness session

A coding harness keeps its own conversation. When it reports a session id,
`result` carries it as `native_session_id` (and `--json` output carries the
same field). Pass it back on the next turn:

```sh
vyane dispatch "now add tests" --target builder --resume <native_session_id> --events ndjson
```

`--resume` is accepted only when all of these hold; otherwise the command
prints an input error and exits 2 before anything runs:

- one target, no failover chain, and not `--target auto`;
- a harness whose adapter passes the id through: `claude-code`, `codex-cli`,
  `cursor-cli` or `grok-build`;
- no `--session` (a logical session keeps its own state) and no `--detach`;
- `--sandbox read-only`. Resuming with `write` or `full` is refused for now: a
  resumed CLI session can carry its own working directory, and Vyane does not
  yet check that it matches the pinned `--workdir`. Grok Build refuses
  read-only runs, so in practice it cannot resume yet.

Vyane does not store the native id. The caller keeps it between turns.

## When deltas appear

Incremental events need a streaming path: a single target with no
`--session`. Failover chains and `--session` run through the non-streaming
path: `start`, an optional `usage`, and the terminal event are still printed,
but no deltas. A target whose adapter cannot stream does the same.

What each target reports while streaming:

| target | `text_delta` | `reasoning_delta` | `tool_use` | `tool_result` | `usage` |
| --- | --- | --- | --- | --- | --- |
| direct HTTP | token deltas | when the endpoint sends them | no | no | yes |
| Claude Code | one per assistant message | no | yes | no | yes |
| Codex CLI | one per agent message | no | yes | no | yes |
| Cursor CLI (`cursor-cli`) | one per assistant segment | yes | yes | yes | yes |
| Grok Build (`grok-build`) | one per assistant segment | yes | yes | yes | yes |
| other explicit-only harnesses | no streaming | | | | |

Cursor and Grok Build are explicit-only: they need `--allow-explicit-harness`.
Their adapters read the CLI's `stream-json` output. What these two CLIs do
not provide here:

- No token-by-token answer text. Cursor's `--stream-partial-output` repeats
  text segments, so it is not used; text arrives one segment at a time.
- No permission or question events. Print mode never asks; permissions are
  fixed up front (`--sandbox`).
- Cursor runs only `read-only` (`--mode ask`) or `full`. `write` is refused by
  the adapter. On a fresh directory Cursor first asks the user to trust the
  workspace; the adapter never passes `--trust`, so trust the directory once
  in Cursor itself.
- On Windows, Cursor is installed as `cursor-agent.cmd`. Vyane refuses to pass
  a prompt containing characters that `cmd.exe` would interpret through that
  wrapper; point the configuration at the real executable instead.
- Grok Build refuses `read-only`, and `write` / `full` need a pinned working
  directory that the Grok adapter does not accept yet, so `vyane dispatch`
  cannot run Grok Build today. Its streaming works when the adapter is called
  directly without a pinned directory.

There is no permission-request event for any target. Harness runs are
non-interactive: the permission level is fixed up front by `--sandbox`, and no
harness asks a question during a run.
