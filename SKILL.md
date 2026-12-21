---
name: omp-delegate
description: "Delegate to local oh-my-pi (omp) from another agent or script. Use for reusable async workers, mid-task messages, multi-turn follow-ups, worktrees, headless JSON or RPC. 调用 omp、让其他模型委派给 omp、异步子任务、途中纠偏、跨轮复用、omp_job.py。Inside omp prefer the native task tool for ordinary subagents."
---

# Delegate work to omp

Inside omp, use the native `task` tool for ordinary subagents. Spawn another
`omp` only when the caller needs a separate process, workspace, model or
persistent thread. Don't recursively delegate the same assignment.

| Caller needs | Start with |
|---|---|
| An agent to start, message and reuse | `scripts/omp_job.py spawn` |
| One answer | `omp -p --no-session` |
| One validated JSON value | `omp -p --output-schema ...` (text mode) |
| Timeline, tool calls or usage | `omp -p --mode json` (JSON Lines) |
| Follow-ups across processes | `--session-id` or `--resume` |
| Worktree, logs and a check/fix loop | `scripts/omp_job.py` |
| Embed the protocol in a host | RPC; use `omp acp` for ACP clients |

Check `omp --version` and `omp --help` when deploying to another machine.
These examples target 19.8.6. Resolve `scripts/` relative to this skill's
installation directory, **not** the target repository. The helpers use Python
3.9+ stdlib; the job runner requires POSIX. Native CLI examples need no Python.

## Default for collaboration: a named async worker

Set `SKILL_DIR` to the directory containing this file and `REPO` to the
absolute project path. Keep the same private `OMP_JOBS` root across calls
(default `~/.cache/omp-jobs`). Choose a name unique to the parent/task. Set
`MODEL` to a configured **chat** model (`provider/model`, not a batch-only
endpoint); omit `--model` if the configured default is appropriate. A worker
keeps this choice across turns. A provider error is a failed turn, not an
invitation to silently retry on another provider.

```sh
J="$SKILL_DIR/scripts/omp_job.py"
python3 "$J" spawn --job Parser --cwd "$REPO" --model "$MODEL" --worktree -f task.md
# Keep working. If requirements change mid-turn:
python3 "$J" send --job Parser 'Preserve the existing public API.'
# Separate next step, not an interruption:
python3 "$J" follow-up --job Parser 'After the fix, review error handling.'
python3 "$J" wait --job Parser --stream
```

- `spawn`, `send` and `follow-up` return JSON **submission receipts**, not
  answers. Save `job` and `turn`. One turn groups all inputs until the session
  settles, including background wakes. `send` steers at the next available
  boundary; it cannot undo actions already taken. `follow-up` queues until the
  agent would stop. Both start another turn if idle, reviving a parked worker.
- Start independent workers under different names. In a host with background
  completion notifications, run `wait --job Parser --turn N --stream` there
  after submission; otherwise block only when the answer is needed. No polling.
  `--stream` prints progress on stderr. stdout is one JSON object. Read
  `status`: `completed` has the answer in `text`; `question` is **not done**.
  Answer with `reply --job Parser '...'` and wait again. `wait --timeout 30`
  exits 124 if the caller stops waiting; the worker continues. `wait --turn N`
  can retrieve a completed turn after newer work starts.
- The live worker exposes a host tool `parent_message` for progress or a
  blocking question, even with `--no-tools`. It cannot run a host command.
  `status --job Parser` shows the current state and `online`.
  `show --job Parser --log 20` includes recent progress. A question stays open until
  answered, cancelled or timed out. `abort --job Parser` requests cancellation
  and withdraws queued inputs. Wait for `aborted` before reusing the agent.
- The name, workdir, session UUID and turn results persist. One RPC process is
  reused while warm. After 420 idle seconds the worker and omp exit. Set
  `--idle-timeout 0` at spawn to release immediately, or `park --job Parser`
  while idle. Next `send` restores the saved thread; no permanent server.
  `spawn --timeout 3600` bounds each active turn in seconds, including questions.
  Use a host that permits detached processes. `drop` is permanent; park first.
- Live mode uses a local Unix socket and RPC v1; it doesn't register as a
  native `agent://` child. A host that doesn't subscribe via `wait` won't get
  automatic notifications. For an external check/retry loop use `run` below.

## Hand off one bounded task

Specify the goal, owned paths, non-goals, acceptance check and report format.
Include needed context: a subprocess doesn't inherit your conversation. Give
parallel writers disjoint paths or separate worktrees. Ask for evidence and
inspect the actual changes; an exit code alone doesn't prove the task was met.

```sh
# Set REPO to an absolute directory. stdin is read to EOF; no '-' marker.
omp -p --cwd "$REPO" --no-session --max-time 5m \
  --no-tools --tools read,grep,glob --approval-mode always-ask <<'TASK'
Locate where this project loads configuration. Cite the entry point and
precedence rules with file:line evidence. Report any gaps; do not edit.
TASK
```

- For a supplied passage with no repository access needed, use `--no-tools`
  alone and add `--no-context-files --no-rules --no-skills` to omit those
  prompt sources. For trusted coding work keep project instructions enabled.
- `--tools` alone is not an isolation boundary. `--no-tools` keeps only named
  built-ins and disables MCP, LSP, extensions (including provider plugins) and
  memory. Schema runs also get `yield`. Read tools can access other paths or
  URLs. `--cwd`, `--profile`, approval modes and worktrees are **not sandboxes**.
  Use OS isolation for untrusted code. Headless approval prompts are refused;
  don't silently escalate permissions. Default `yolo` allows writes and exec.
- Use `--model provider/model` when identity matters. Each call uses configured
  credentials. `--max-cost USD` stops new requests, not spend already in flight.
  Set an outer timeout longer than `--max-time`. Add `--wait-async` when the
  answer depends on background results, even if `async.printWake` is disabled.
  Don't rely on it to join arbitrary detached commands.

## Data vs events

For automation, let omp validate the result. Keep the default **strict** mode,
check the exit status **before** parsing stdout and keep stderr separate.

```sh
schema='{"type":"object","properties":{"label":{"type":"string","enum":["bug","feature"]}},"required":["label"],"additionalProperties":false}'
result=$(omp -p --no-session --no-tools --no-context-files --no-skills --no-rules \
  --max-time 2m --output-schema "$schema" 'Classify: Blank input crashes the parser.') || exit $?
printf '%s\n' "$result"
```

`--output-schema` accepts inline JSON or a schema path (JSON Schema or JTD).
Only text mode prints the assembled result, including multi-section answers.
Nonzero means discard stdout, even if it looks valid: `1` run/persistence
failure or timeout, `2` usage, `3` cost limit, `4` no valid schema result.

`--mode json` instead emits a session header and events. Stream directly for
live progress. Don't treat a text delta, tool preamble, retry or nonterminal
`agent_end` as success. For **plain text plus metadata**, use the helper:

```sh
python3 "$SKILL_DIR/scripts/omp_run.py" --cwd "$REPO" --no-tools \
  --tools read,grep,glob --wait-async --max-time 5m --timeout 330 < task.md
```

It defaults to ephemeral JSON summary (`ok`, `exit_code`, `text`, final-message
`usage` and `model` when available). `ok` requires exit 0 and terminal assistant
text. `--text` prints just that answer. `--raw-events` returns buffered JSONL.
Don't use this text extractor for schema runs.

## Follow-ups and coding jobs

For one saved thread, allocate a lowercase UUID once and store it with the task.
Use a private directory; don't share a session between concurrent writers.

```sh
omp -p --cwd "$REPO" --session-dir "$THREAD" --session-id "$ID" --max-time 5m < task.md
# Only after success: require that exact saved conversation.
omp -p --cwd "$REPO" --session-dir "$THREAD" --resume "$ID" --max-time 5m < followup.md
```

`--session-id` opens **or creates**; `--resume` selects an existing ID or path.
`--continue` can select the wrong thread in shared storage. `--restore` is
interactive crash recovery, not a headless follow-up.

For implementation work that needs isolation and external verification, set
`SKILL_DIR` to the directory containing this file. Replace the check with a
trusted, focused command for the repository.

```sh
J="$SKILL_DIR/scripts/omp_job.py"
python3 "$J" run --job parser --cwd "$REPO" --worktree --max-time 20m \
  --check 'pytest -q tests/test_parser.py' --fix-rounds 1 -f task.md
python3 "$J" show --job parser --log 20
python3 "$J" send --job parser --fix-rounds 1 'Also handle whitespace-only input.'
```

- `--worktree` starts from committed `HEAD` on `omp/parser`; local edits aren't
  copied. Without it the job edits the supplied directory. New jobs pin the
  session UUID and wait for async work. `send` reuses the workdir and check.
- `--check` runs in the host shell, **outside** omp approvals. Its failure tail
  goes back to the model for up to `--fix-rounds` retries (default 2, 0 disables
  retries). Timeouts apply per round/check. `ok` requires a successful final
  response and a passing check if configured. Use `--json` for the report.
- `list` shows jobs. Under the job directory inspect `log.txt`, `result.json`
  (batch) or `state.json` and numbered turn results (live). Treat prompts,
  session data, raw `events.jsonl` and check output as sensitive.
- Review tracked **and untracked** files in `workdir`. By default the agent
  doesn't commit: merging the branch alone won't transfer uncommitted edits.
  Preserve or integrate the work before `python3 "$J" drop --job parser`.
  Drop refuses dirty worktrees and unmerged branches; `--keep-branch` retains
  a clean branch, not loose files. Drop deletes the job's logs and session.

## Live RPC

Prefer the official `omp-rpc` Python distribution (`RpcClient`) for new hosts.
For a serial stdlib demo use `python3 "$SKILL_DIR/scripts/omp_rpc.py" --json --cwd "$REPO" < task.md`.
Don't put `scripts/` on the official client's import
path: both use the module name `omp_rpc`.

Match `prompt_result` by request ID; acknowledgement alone isn't completion.
A synchronous local command can finish in the response itself. Wait for session
quiescence before recycling the process. See [RPC lifecycle](references/rpc-protocol.md)
and, inside omp, `omp://rpc.md` and `omp://cli-reference.md`.
