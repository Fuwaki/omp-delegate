# omp RPC protocol (working guide)

Canonical source: `omp://rpc.md` shipped with the installed omp (checked against
omp 19.8.6). This page is a concise guide for this skill's serial client, not a
copy of the full schema. The installed document and `rpc-types.ts` win.

## Two clients, one import name

Both this skill's client and the official Python SDK use the module name
`omp_rpc`:

- `scripts/omp_rpc.py` — minimal stdlib client (`RpcSession`, `Turn`,
  `RpcError`, `RpcClosed`). One child process, one live session, one request or
  prompt at a time; protocol **v1** JSONL only. Defaults to `--no-ui`, collects
  streaming assistant `text_delta`s and final `message_end` text, reads
  `prompt_result` / `session_settled`, and exposes `get_state`, `set_model`,
  `abort`. It does not negotiate v2, reassemble `rpc_chunk`, correlate
  concurrent commands, page history, or serve host tools, URI schemes, or
  extension UI requests.
- Official Python SDK package **`omp-rpc`** (repo `sdk/python/omp-rpc`), imported
  as `from omp_rpc import RpcClient`. Generated typed commands/notifications,
  v2 negotiation and chunk reassembly, automatic history paging, extension UI,
  host tools/URI schemes, listeners, and concurrent request correlation. Use it
  for large histories, large events, host integration, or concurrent commands.

Avoid shadowing: do not put `scripts/` on `sys.path` (or copy `omp_rpc.py` into
a venv/site-packages) in a process that imports the official `omp_rpc`; the
file wins and `RpcClient` disappears. Conversely, an installed package can
shadow the script when it is imported by name from elsewhere. Run the script by
path/CLI, or load it via `importlib.util.spec_from_file_location` under another
module name if both are present.

## Transport and startup

```sh
omp --mode rpc [regular CLI flags]
```

- Custom newline-delimited JSON over stdio, not JSON-RPC 2.0.
- **stdin**: commands, extension UI responses, host tool/URI results.
- **stdout**: `ready` frame, command responses, session/agent events, extension
  UI and host tool/URI requests, `prompt_result`, `session_settled`, notices.
- Startup writes `ready` before commands, advertising protocol version 1,
  supported versions `[1, 2]`, `maxFrameBytes: 1048576`,
  `maxReassembledFrameBytes: 67108864`, and `supportsBashExcludeFromContext`.
- v1 physical stdout frames are one JSON object plus `\n`, capped at 1 MiB.
  Inbound frames are always one unchunked JSONL object. v2 is opt-in with
  `negotiate_protocol` and carries oversized stdout objects in validated
  base64 `rpc_chunk` sequences up to 64 MiB reassembled. Our client stays on v1:
  oversized command responses fail with `RPC response exceeded the transport
  limit`; oversized events may have strings/fields elided. Use paged history or
  the official client for large payloads.
- Server backpressure spools up to 128 MiB and fails rather than silently
  dropping frames. Closing stdin drains accepted work, disposes the session, and
  exits; clients must keep reading stdout, including during shutdown (no write
  progress for 30 s fails delivery with exit code 1).
- Startup resume (`--continue`/`--resume`) whose saved model cannot be restored
  writes an error `notice` (`source: "session-model-restore"`) and exits 1 with
  **no** `ready` frame. Our `start()` closes and reaps the child and includes
  the last error notice in the raised `RpcClosed`/`TimeoutError`. Start without
  resume and use `open_session`/`switch_session` with `provider`/`modelId` to
  recover in-process.

## Requests and prompt completion

- Commands take an optional `id`. Responses echo it:
  `{type:"response", id?, command, success:true, data?}` or
  `{success:false, error, code?}`. Match responses by `id`, not emission order;
  `bash`, `predict_word`, and similar commands dispatch concurrently.
- The minimal client is **serial**: it sends one request at a time and discards
  frames that do not match the current request/prompt.
- Prompt:
  `{id, type:"prompt", message, images?, streamingBehavior?:"steer"|"followUp"}`.
  The `success:true` response acknowledges **admission** (idle turn started or
  message queued), not completion.
- **Synchronous local completion**: a builtin/custom slash command that finishes
  locally sends `success:true` with `data:{agentInvoked:false}`. No
  `prompt_result` follows and no `session_settled` is guaranteed. `prompt()`
  returns `Turn(status="local", text="", settled=False)` and `prompt_and_wait()`
  returns immediately instead of waiting for a nonexistent settle frame. (The
  minimal client does not collect `command_output` frames.)
- Every other accepted prompt completes exactly once through one
  `prompt_result` with the same `id`:
  `{type:"prompt_result", id, agentInvoked, status:"completed"|"aborted"|"error",
  error?, sessionSettled}`. In this frame `agentInvoked:false` means the prompt
  finished locally or failed before reaching the agent.
- `status:"error"` carries
  `error:{message, provider?, model?, httpStatus?, retryable, code?}` (for
  example `code:"cost_cap"`). A provider failure is still a successful command:
  the response was `success:true`; inspect `prompt_result`. The minimal client
  stores the object on `Turn.error`; the CLI prints it to stderr in text mode
  and includes `"error"` in `--json`.
- A prompt that fails before reaching the agent may also emit the legacy
  failure response (same `id`) before its `prompt_result`. The minimal client
  raises `RpcError(error)` at that failure response; all other prompt
  completion/error outcomes are returned as `Turn` fields.

## Answer vs yield vs quiescence

- `prompt_result` reports the **agent yield** (turn answered, aborted, taken
  back from a queue, or finished locally/pre-dispatch). Use it to present the
  answer.
- An `agent_end` with `yielded:false` is retry, compaction, or continuation,
  not a finished turn; `isTerminal:false` means maintenance/async delivery will
  resume the session.
- `session_settled` means **quiescence**: no live/queued run, no steer/follow-up
  input, no background job (auto-backgrounded `bash`, async `task`, `eval`) or
  pending delivery can wake the agent. It follows the `prompt_result` of the
  final yield and is emitted once per activity stretch. A prompt that never
  reached the agent does not guarantee one when no stretch was open.
- `prompt_result.sessionSettled:true` means the session is already done;
  `false` means a `session_settled` frame follows. `get_state` reports
  `isSettled` and `hasPendingAsyncWork` for mid-stream attachment. Wait on
  `session_settled` (or `isSettled`) before pausing/recycling the process.
- `prompt_and_wait()` shares **one** deadline between obtaining
  `prompt_result` and waiting for `session_settled`; it returns immediately for
  `status:"local"` or `sessionSettled:true`.

## Errors and limits

- Malformed JSON on stdin yields a recoverable `command:"parse"` failure
  without an `id`. The minimal client skips blank, malformed, and non-object
  stdout lines, and ignores unknown frames.
- Command failure: `success:false` with an `error` string and optional
  machine-readable `code` (`session_busy`, `stale_cursor`, `entry_not_found`,
  etc.). `request()` raises `RpcError`.
- Framing limits: 1 MiB physical v1 frame, 64 MiB `maxReassembledFrameBytes`,
  validated v2 chunks, overflow errors/`rpc_frame_error`; large history belongs
  on `get_messages_page` or the official client.
- Extension UI/host integration: our client passes `--no-ui` by default, so
  dialogs resolve to defaults and extension presentation is dropped (RPC mode
  emits no UI requests except host `login`). It does not answer
  `extension_ui_request`, `host_tool_call`, `host_uri_request`, or subscribe to
  subagent frames; use the official client for those.
- Session flags in `RpcSession`: `continue_session=True` adds `--continue`
  regardless of `--session-dir`, and suppresses `--no-session`; `--session-dir`
  or `keep_session=True` persists without `--no-session`; otherwise the minimal
  client adds `--no-session`.

## Common commands (see `omp://rpc.md` for all payloads)

- Prompting: `prompt`, `steer`, `follow_up`, `abort`, `abort_and_prompt`,
  `abort_and_restore_queue`, `abort_and_deliver_queue`, `remove_queued_message`,
  `promote_queued_message`, `resume`, `clear_context`.
- State/session: `get_state`, `set_model`, `cycle_model`,
  `get_available_models`, `set_thinking_level`, `set_fast_mode`,
  `set_slow_mode`, `get_entries`, `get_tree`, `get_messages` /
  `get_messages_page`, `new_session`, `open_session`, `switch_session`,
  `branch`, `fork`, `navigate_tree`, `handoff`, `compact`, `get_session_stats`,
  `get_session_lease`, `get_last_assistant_text`, `set_session_name`.
- Execution/queues: `bash`, `abort_bash`, `set_steering_mode`,
  `set_follow_up_mode`, `set_interrupt_mode`, `set_auto_compaction`,
  `set_auto_retry`, `abort_retry`, `set_cache_warming`, `set_event_filter`,
  `get_subagents`, `set_subagent_subscription`, `cancel_subagent`.
- Host/integration: `set_host_tools`, `set_host_uri_schemes`, `login`/`logout`,
  `set_ask_dialog`, `btw`, `predict_word`, `extension_ui_response`.
