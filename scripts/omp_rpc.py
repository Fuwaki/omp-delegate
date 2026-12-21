#!/usr/bin/env python3
"""Minimal stdlib client for `omp --mode rpc` (serial, protocol v1 JSONL).

Library use:
    from omp_rpc import RpcSession

    with RpcSession(cwd="/work/project") as session:
        turn = session.prompt("Summarize the repo")
        print(turn.text)

    # Multi-turn keeps the same process/session:
        turn2 = session.prompt("Now list the riskiest files")

CLI demo:
    python3 omp_rpc.py --stream --cwd /work/project "Summarize the repo"

A prompt is acknowledged immediately. Completion is either the matching
`prompt_result` or, for synchronous local commands, the response carrying
`data.agentInvoked: false` (no `prompt_result` or guaranteed `session_settled`).
`prompt_and_wait()` waits for `prompt_result` and, when needed,
`session_settled` under one timeout; local completions return immediately.
"""

from __future__ import annotations

import argparse
import json
import queue
import shutil
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterable


class RpcError(RuntimeError):
    pass


class RpcClosed(RpcError):
    pass


@dataclass
class Turn:
    status: str
    text: str = ""
    settled: bool = False
    usage: dict[str, Any] | None = None
    model: str | None = None
    events: int = 0
    duration_ms: int = 0
    error: Any = None


class RpcSession:
    """Owns one `omp --mode rpc` process and one live session."""

    def __init__(
        self,
        *,
        cwd: str | None = None,
        model: str | None = None,
        thinking: str | None = None,
        session_dir: str | None = None,
        continue_session: bool = False,
        keep_session: bool = False,
        no_ui: bool = True,
        extra: Iterable[str] | None = None,
        omp: str | None = None,
    ) -> None:
        self._omp = omp or shutil.which("omp")
        if not self._omp:
            raise RpcError("omp not found on PATH")
        self._cwd = cwd
        self._model = model
        self._thinking = thinking
        self._session_dir = session_dir
        self._continue = continue_session
        self._keep_session = keep_session
        self._no_ui = no_ui
        self._extra = list(extra or [])
        self._proc: subprocess.Popen[str] | None = None
        self._queue: "queue.Queue[str | None]" = queue.Queue()
        self._reader: threading.Thread | None = None
        self._id = 0
        self._ready = False

    # -- lifecycle ---------------------------------------------------------

    def _argv(self) -> list[str]:
        argv = [self._omp, "--mode", "rpc"]
        if self._no_ui:
            argv.append("--no-ui")
        if self._model:
            argv += ["--model", self._model]
        if self._thinking:
            argv += ["--thinking", self._thinking]
        if self._cwd:
            argv += ["--cwd", self._cwd]
        if self._session_dir:
            argv += ["--session-dir", self._session_dir]
        if self._continue:
            argv.append("--continue")
        elif not self._session_dir and not self._keep_session:
            argv.append("--no-session")
        argv += self._extra
        return argv

    def start(self, timeout: float = 30.0) -> "RpcSession":
        if self._proc is not None:
            return self
        self._queue = queue.Queue()
        proc = subprocess.Popen(
            self._argv(),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=None,  # inherit: progress/logs stay visible, no pipe deadlock
            text=True,
            bufsize=1,
        )
        self._proc = proc
        last_notice: str | None = None
        try:
            self._reader = threading.Thread(
                target=self._read_loop, args=(proc.stdout,), daemon=True
            )
            self._reader.start()
            deadline = time.monotonic() + timeout
            while True:
                frame = self.next_frame(self._remaining(deadline))
                kind = frame.get("type")
                if kind == "ready":
                    self._ready = True
                    return self
                if kind == "available_commands_update":
                    continue
                if kind == "notice" and frame.get("level") == "error":
                    message = frame.get("message")
                    if message:
                        last_notice = str(message)
        except BaseException as exc:
            self.close(timeout=1.0)
            if last_notice:
                if isinstance(exc, RpcClosed):
                    raise RpcClosed(f"{exc}: {last_notice}") from exc
                if isinstance(exc, TimeoutError):
                    raise TimeoutError(f"{exc}: {last_notice}") from exc
            raise

    def close(self, timeout: float = 10.0) -> None:
        proc, self._proc = self._proc, None
        if proc is None:
            return
        try:
            if proc.stdin:
                proc.stdin.close()
        except OSError:
            pass
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.terminate()
            try:
                proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        reader, self._reader = self._reader, None
        if (
            reader is not None
            and reader is not threading.current_thread()
            and reader.is_alive()
        ):
            reader.join(timeout=2.0)
        if proc.stdout is not None:
            try:
                proc.stdout.close()
            except OSError:
                pass

    def __enter__(self) -> "RpcSession":
        return self.start()

    def __exit__(self, *exc: Any) -> None:
        self.close()

    # -- transport ---------------------------------------------------------

    def _read_loop(self, stream: Any) -> None:
        try:
            for line in stream:
                self._queue.put(line)
        except (OSError, ValueError):
            pass
        finally:
            self._queue.put(None)

    @staticmethod
    def _remaining(deadline: float) -> float:
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("timed out waiting for omp rpc frame")
        return left

    def next_frame(self, timeout: float = 30.0) -> dict[str, Any]:
        if self._proc is None:
            raise RpcClosed("session is not running")
        deadline = time.monotonic() + timeout
        while True:
            wait = deadline - time.monotonic()
            try:
                if wait <= 0:
                    line = self._queue.get_nowait()
                else:
                    line = self._queue.get(timeout=wait)
            except queue.Empty:
                raise TimeoutError("timed out waiting for omp rpc frame") from None
            if line is None:
                raise RpcClosed("omp rpc process closed stdout")
            line = line.strip()
            if not line:
                continue
            try:
                frame = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(frame, dict):
                return frame

    def _new_id(self) -> str:
        self._id += 1
        return f"req_{self._id}"

    def send(self, command: dict[str, Any]) -> None:
        if self._proc is None or self._proc.stdin is None:
            raise RpcClosed("session is not running")
        line = json.dumps(command, ensure_ascii=False)
        self._proc.stdin.write(line + "\n")
        self._proc.stdin.flush()

    def request(self, command: dict[str, Any], timeout: float = 30.0) -> dict[str, Any]:
        rid = command.setdefault("id", self._new_id())
        self.send(command)
        deadline = time.monotonic() + timeout
        while True:
            frame = self.next_frame(self._remaining(deadline))
            if frame.get("type") == "response" and frame.get("id") == rid:
                if not frame.get("success"):
                    raise RpcError(str(frame.get("error", "rpc command failed")))
                return frame.get("data") or {}

    # -- prompting ---------------------------------------------------------

    def prompt(
        self,
        message: str,
        *,
        timeout: float = 600.0,
        on_delta: Callable[[str], None] | None = None,
        streaming_behavior: str | None = None,
    ) -> Turn:
        deadline = time.monotonic() + timeout
        return self._prompt_until(
            message,
            deadline=deadline,
            on_delta=on_delta,
            streaming_behavior=streaming_behavior,
        )

    def _prompt_until(
        self,
        message: str,
        *,
        deadline: float,
        on_delta: Callable[[str], None] | None = None,
        streaming_behavior: str | None = None,
    ) -> Turn:
        rid = self._new_id()
        command: dict[str, Any] = {"id": rid, "type": "prompt", "message": message}
        if streaming_behavior:
            command["streamingBehavior"] = streaming_behavior
        self.send(command)

        started = time.monotonic()
        acknowledged = False
        text: str | None = None
        deltas: list[str] = []
        usage: dict[str, Any] | None = None
        model: str | None = None
        events = 0

        while True:
            frame = self.next_frame(self._remaining(deadline))
            events += 1
            kind = frame.get("type")

            if kind == "response" and frame.get("id") == rid:
                if not frame.get("success"):
                    raise RpcError(str(frame.get("error", "prompt failed")))
                data = frame.get("data") or {}
                if not acknowledged:
                    if data.get("agentInvoked") is False:
                        return Turn(
                            status="local",
                            text="",
                            events=events,
                            duration_ms=int((time.monotonic() - started) * 1000),
                        )
                    acknowledged = True
                    # Frames before admission belong to earlier activity.
                    text = None
                    deltas = []
                    usage = None
                    model = None
                continue

            if kind in ("message_start", "message_end"):
                if kind == "message_start":
                    text = None
                    deltas = []
                    continue
                msg = frame.get("message")
                if isinstance(msg, dict) and msg.get("role") == "assistant":
                    text = _message_text(msg)
                    deltas = []
                    usage = msg.get("usage") or usage
                    provider, name = msg.get("provider"), msg.get("model")
                    if provider and name:
                        model = f"{provider}/{name}"
                    elif name:
                        model = name
                continue

            if kind == "message_update":
                text = None
                inner = frame.get("assistantMessageEvent") or {}
                if inner.get("type") == "text_delta":
                    delta = inner.get("delta")
                    if isinstance(delta, str):
                        deltas.append(delta)
                        if on_delta:
                            on_delta(delta)
                continue

            if kind == "prompt_result" and frame.get("id") == rid:
                if text is None:
                    text = "".join(deltas)
                return Turn(
                    status=str(frame.get("status", "unknown")),
                    text=text,
                    settled=bool(frame.get("sessionSettled")),
                    usage=usage,
                    model=model,
                    events=events,
                    duration_ms=int((time.monotonic() - started) * 1000),
                    error=frame.get("error"),
                )

    def prompt_and_wait(
        self,
        message: str,
        *,
        timeout: float = 600.0,
        on_delta: Callable[[str], None] | None = None,
        streaming_behavior: str | None = None,
    ) -> Turn:
        deadline = time.monotonic() + timeout
        turn = self._prompt_until(
            message,
            deadline=deadline,
            on_delta=on_delta,
            streaming_behavior=streaming_behavior,
        )
        if turn.status == "local" or turn.settled:
            return turn
        while True:
            frame = self.next_frame(self._remaining(deadline))
            if frame.get("type") == "session_settled":
                turn.settled = True
                return turn

    # -- convenience -------------------------------------------------------

    def get_state(self, timeout: float = 30.0) -> dict[str, Any]:
        return self.request({"type": "get_state"}, timeout=timeout)

    def set_model(self, provider: str, model_id: str, timeout: float = 30.0) -> dict[str, Any]:
        return self.request(
            {"type": "set_model", "provider": provider, "modelId": model_id},
            timeout=timeout,
        )

    def abort(self, timeout: float = 30.0) -> dict[str, Any]:
        return self.request({"type": "abort"}, timeout=timeout)


def _error_text(error: Any) -> str:
    if isinstance(error, dict):
        message = str(error.get("message") or "prompt failed")
        details: list[str] = []
        for key in ("code", "provider", "model", "httpStatus"):
            value = error.get(key)
            if value is not None:
                details.append(f"{key}={value}")
        if error.get("retryable") is True:
            details.append("retryable=true")
        return f"{message} ({', '.join(details)})" if details else message
    if error is None:
        return "prompt failed"
    return str(error)


def _message_text(message: dict[str, Any]) -> str:
    content = message.get("content")
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    return "".join(
        part["text"]
        for part in content
        if isinstance(part, dict)
        and part.get("type") == "text"
        and isinstance(part.get("text"), str)
    )


def parse_args(argv: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run one task over omp RPC.")
    p.add_argument("task", nargs="?", help="Task text; omit to read stdin")
    p.add_argument("--cwd")
    p.add_argument("--model")
    p.add_argument("--thinking")
    p.add_argument("--session-dir")
    p.add_argument("--continue", dest="continue_session", action="store_true")
    p.add_argument("--keep-session", action="store_true")
    p.add_argument("--timeout", type=float, default=600.0)
    p.add_argument("--stream", action="store_true", help="Write text deltas to stderr")
    p.add_argument("--json", action="store_true", help="Print a JSON summary")
    p.add_argument("--extra", nargs=argparse.REMAINDER, help="Extra omp flags")
    return p.parse_args(argv)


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

    def on_delta(delta: str) -> None:
        if args.stream:
            sys.stderr.write(delta)
            sys.stderr.flush()

    try:
        with RpcSession(
            cwd=args.cwd,
            model=args.model,
            thinking=args.thinking,
            session_dir=args.session_dir,
            continue_session=args.continue_session,
            keep_session=args.keep_session,
            extra=args.extra,
        ) as session:
            turn = session.prompt_and_wait(
                task, timeout=args.timeout, on_delta=on_delta
            )
    except (RpcError, TimeoutError) as exc:
        if args.json:
            print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False))
        else:
            print(f"error: {exc}", file=sys.stderr)
        return 1

    if args.stream and turn.text:
        sys.stderr.write("\n")
    if (turn.error is not None or turn.status == "error") and not args.json:
        print(f"prompt error: {_error_text(turn.error)}", file=sys.stderr)
    if args.json:
        summary: dict[str, Any] = {
            "ok": turn.status in ("completed", "local"),
            "status": turn.status,
            "text": turn.text,
            "settled": turn.settled,
            "model": turn.model,
            "usage": turn.usage,
            "duration_ms": turn.duration_ms,
            "events": turn.events,
        }
        if turn.error is not None:
            summary["error"] = turn.error
        elif turn.status == "error":
            summary["error"] = {"message": "prompt failed"}
        print(json.dumps(summary, ensure_ascii=False))
    elif turn.text:
        sys.stdout.write(turn.text)
        if not turn.text.endswith("\n"):
            sys.stdout.write("\n")
    return 0 if turn.status in ("completed", "local") else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
