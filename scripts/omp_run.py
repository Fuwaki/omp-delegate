#!/usr/bin/env python3
"""Run one task through the local omp CLI and return the final answer.

Examples:
    python3 omp_run.py "Summarize this repo"
    cat task.md | python3 omp_run.py --cwd /work/project --text
    python3 omp_run.py --no-tools --tools read,grep,glob --max-time 5m "Find TODOs"

Default output is one JSON object:
    {"ok": true, "exit_code": 0, "text": "...", "model": "...",
     "usage": {...}, "duration_ms": 1234, "events": 9}

`ok` requires exit code 0 and terminal assistant text. Use --raw-events for
JSONL, --text for just the answer, or native omp -p --output-schema for data.
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
from typing import Any


def parse_args(argv: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Delegate a task to the local omp CLI.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    p.add_argument("task", nargs="?", help="Task text; omit to read stdin")
    p.add_argument("--cwd", help="Workspace directory (omp --cwd)")
    p.add_argument("--model", help="Model id or role (omp --model)")
    p.add_argument("--thinking", help="Thinking level (off|low|high|...)")
    p.add_argument("--tools", help="Comma-separated tool names")
    p.add_argument("--no-tools", action="store_true", help="Only built-ins named by --tools")
    p.add_argument("--wait-async", action="store_true", help="Wait for background results")
    p.add_argument("--max-cost", help="Stop starting model requests at this USD spend")
    p.add_argument(
        "--approval-mode",
        choices=("always-ask", "always-ask-cached", "write", "yolo"),
        help="Tool approval mode",
    )
    p.add_argument("--max-time", dest="max_time", help="omp session bound, e.g. 10m")
    p.add_argument(
        "--timeout",
        type=float,
        default=600.0,
        help="Subprocess timeout in seconds (default: 600)",
    )
    p.add_argument("--session-dir", help="Session directory for this thread")
    session = p.add_mutually_exclusive_group()
    session.add_argument("--session-id", help="Open or create a session by lowercase UUID")
    session.add_argument(
        "--continue",
        dest="continue_session",
        action="store_true",
        help="Continue the newest session in --session-dir (or cwd)",
    )
    p.add_argument(
        "--keep-session",
        action="store_true",
        help="Do not pass --no-session (persist by default)",
    )
    p.add_argument("--no-lsp", action="store_true", help="Disable LSP integration")
    p.add_argument(
        "--raw-events",
        action="store_true",
        help="Print the raw JSONL event stream instead of a summary",
    )
    p.add_argument(
        "--text",
        action="store_true",
        help="Print only the final assistant text",
    )
    p.add_argument(
        "--extra",
        nargs=argparse.REMAINDER,
        help="Extra omp flags after --extra (must be last)",
    )
    return p.parse_args(argv)


def build_argv(args: argparse.Namespace) -> list[str]:
    omp = shutil.which("omp")
    if not omp:
        raise SystemExit("omp not found on PATH")

    argv = [omp, "-p", "--mode", "json"]
    if args.model:
        argv += ["--model", args.model]
    if args.thinking:
        argv += ["--thinking", args.thinking]
    if args.cwd:
        argv += ["--cwd", args.cwd]
    if args.tools:
        argv += ["--tools", args.tools]
    if args.approval_mode:
        argv += ["--approval-mode", args.approval_mode]
    if args.max_time:
        argv += ["--max-time", args.max_time]
    if args.max_cost:
        argv += ["--max-cost", args.max_cost]
    if args.session_dir:
        argv += ["--session-dir", args.session_dir]
    if args.session_id:
        argv += ["--session-id", args.session_id]
    elif args.continue_session:
        argv += ["--continue"]
    elif not (args.keep_session or args.session_dir):
        argv += ["--no-session"]
    for flag in ("no_lsp", "no_tools", "wait_async"):
        if getattr(args, flag):
            argv.append("--" + flag.replace("_", "-"))
    if args.extra:
        argv += list(args.extra)
    return argv


def message_text(message: dict[str, Any]) -> str:
    content = message.get("content")
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    out: list[str] = []
    for part in content:
        if isinstance(part, dict) and part.get("type") == "text":
            text = part.get("text")
            if isinstance(text, str):
                out.append(text)
    return "".join(out)


class FinalAnswer:
    """Track the last turn without retaining tool output or replaying deltas."""

    def __init__(self) -> None:
        self.message: dict[str, Any] = {}
        self.terminal = False

    def observe(self, event: dict[str, Any]) -> None:
        kind = event.get("type")
        if kind in ("agent_start", "turn_start", "auto_retry_start"):
            self.message = {}
            self.terminal = False
        elif kind == "message_end":
            msg = event.get("message") or {}
            if msg.get("role") == "assistant":
                self.message = msg
                self.terminal = False
        elif kind == "agent_end":
            self.terminal = (event.get("isTerminal") is not False
                             and event.get("yielded") is not False
                             and not event.get("awaitingAsyncWork"))
            # A compacted end frame can omit messages already sent by message_end.
            for msg in reversed(event.get("messages") or []):
                if msg.get("role") == "assistant":
                    self.message = msg
                    break

    @property
    def text(self) -> str:
        if not self.terminal or self.message.get("stopReason") not in (None, "stop"):
            return ""
        text = message_text(self.message)
        return text if text.strip() else ""


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    if args.task is not None:
        task = args.task
    elif not sys.stdin.isatty():
        task = sys.stdin.read()
    else:
        print("error: no task text (pass an argument or pipe stdin)", file=sys.stderr)
        return 2
    if not task.strip():
        print("error: empty task", file=sys.stderr)
        return 2

    cmd = build_argv(args)
    started = time.monotonic()
    try:
        proc = subprocess.run(
            cmd,
            input=task,
            text=True,
            capture_output=True,
            timeout=args.timeout,
        )
        stdout = proc.stdout
        stderr = proc.stderr
        code = proc.returncode
        timed_out = False
    except subprocess.TimeoutExpired as exc:
        stdout = exc.stdout or ""
        stderr = exc.stderr or ""
        if isinstance(stdout, bytes):
            stdout = stdout.decode("utf-8", "replace")
        if isinstance(stderr, bytes):
            stderr = stderr.decode("utf-8", "replace")
        code = 124
        timed_out = True

    if args.raw_events:
        sys.stdout.write(stdout)
        if stderr and code != 0:
            sys.stderr.write(stderr[-2000:])
        return code if code >= 0 else 1

    answer = FinalAnswer()
    count = 0
    for line in stdout.split("\n"):
        if not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        count += 1
        answer.observe(event)
    text = answer.text if code == 0 else ""
    usage = answer.message.get("usage")
    provider = answer.message.get("provider")
    model = answer.message.get("model")

    result: dict[str, Any] = {
        "ok": code == 0 and bool(text),
        "exit_code": code,
        "text": text or "",
        "duration_ms": int((time.monotonic() - started) * 1000),
        "events": count,
    }
    if provider and model:
        result["model"] = f"{provider}/{model}"
    elif model:
        result["model"] = model
    if usage:
        result["usage"] = usage
    if timed_out:
        result["error"] = f"timeout after {args.timeout:g}s"
    elif code != 0 or not text:
        tail = (stderr or "").strip()
        result["error"] = (tail[-2000:] or answer.message.get("errorMessage") or
                           (f"omp exited {code}" if code else "no terminal assistant text"))

    if args.text:
        if text:
            sys.stdout.write(text)
            if not text.endswith("\n"):
                sys.stdout.write("\n")
        else:
            sys.stderr.write(result.get("error", "no answer") + "\n")
    else:
        sys.stdout.write(json.dumps(result, ensure_ascii=False) + "\n")

    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
