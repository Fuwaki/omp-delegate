#!/usr/bin/env python3
"""Run omp as a named, resumable coding job with live logs and verification.

Live jobs return receipts immediately. Reuse the same name after idle parking:

    omp_job.py spawn --job NAME --cwd REPO [--worktree] TASK
    omp_job.py send --job NAME CORRECTION       # steer now, or start a new turn
    omp_job.py follow-up --job NAME NEXT        # queue behind current work
    omp_job.py wait --job NAME [--stream]       # finish or question from the worker
    omp_job.py reply --job NAME ANSWER
    omp_job.py status|abort|park --job NAME

Blocking batch jobs with external checks:

    omp_job.py run   --job NAME --cwd REPO [--worktree] [--check CMD] [--fix-rounds N] TASK|-f FILE|stdin
    omp_job.py send  --job NAME [--check CMD] [--fix-rounds N] FOLLOW-UP   # same session, same workdir
    omp_job.py list                                                        # jobs and their state
    omp_job.py show  --job NAME [--log N]                                  # result + last N log lines
    omp_job.py drop  --job NAME [--keep-branch]                            # remove job (+ its worktree)

Every job lives in $OMP_JOBS (default ~/.cache/omp-jobs)/NAME:
    meta.json    workdir, branch, base commit, session dir, settings
    log.txt      one line per tool call / check, written live (tail -f it)
    events.jsonl raw omp event stream of every round
    result.json  final state of the last run/send (also printed with --json)
    session/     persistent conversation, pinned by session UUID for new jobs

--worktree creates a git worktree on branch omp/NAME (from HEAD of --cwd) under
the job dir. This is not a sandbox. --check runs a trusted shell
command in the workdir after each round; on failure the tail of its output is
sent back to omp, up to --fix-rounds times. The summary reports what changed
(git diff --stat against the base commit), check results, tool counts, tokens.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter, deque
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import omp_live
from omp_run import FinalAnswer

JOBS = Path(os.environ.get("OMP_JOBS", Path.home() / ".cache" / "omp-jobs")).resolve()

CONTRACT = """You are executing a delegated implementation task for a planning agent.
- Work only inside the working directory; follow the code style already there.
- Do not run `git commit`, `git push`, or rewrite history unless the task says so.
- Prefer finishing the task over asking questions; if something is truly blocked, say exactly what.
- Run the relevant build/tests yourself before finishing when they exist.
- End with a report in this exact shape:
## Summary
<what you did, 2-6 bullets>
## Files
<changed files, one per line>
## Verification
<commands run and their outcome>
## Open issues
<anything unfinished, risky, or assumed; "none" if none>"""


# ----------------------------------------------------------------- helpers

def sh(cmd: list[str] | str, cwd: Path | str, **kw: Any) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=cwd, text=True, capture_output=True,
                          shell=isinstance(cmd, str), **kw)


def git(cwd: Path | str, *args: str) -> str:
    p = sh(["git", *args], cwd)
    if p.returncode != 0:
        raise SystemExit(f"git {' '.join(args)}: {p.stderr.strip()}")
    return p.stdout.strip()


def is_git(path: Path) -> bool:
    return sh(["git", "rev-parse", "--is-inside-work-tree"], path).returncode == 0


def job_dir(name: str) -> Path:
    if not name or "/" in name or name.startswith("."):
        raise SystemExit(f"bad job name: {name!r}")
    return JOBS / name


def load_meta(name: str) -> dict[str, Any]:
    path = job_dir(name) / "meta.json"
    if not path.exists():
        raise SystemExit(f"no job {name!r} (looked in {path.parent})")
    return json.loads(path.read_text())


@contextmanager
def exclusive_job(name: str):
    """Serialize send/drop with the entire run, including verification and retries."""
    jd = job_dir(name)
    try:
        fd = os.open(jd, os.O_DIRECTORY | os.O_RDONLY)
    except FileNotFoundError:
        raise SystemExit(f"no job {name!r}") from None
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit(f"job {name!r} is running") from None
        pid = jd / "pid"
        if pid.exists() and _alive(int(pid.read_text())):
            raise SystemExit(f"job {name!r} is running")
        yield
    finally:
        os.close(fd)


def save_json(path: Path, obj: Any) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n")
    tmp.replace(path)


def read_task(args: argparse.Namespace) -> str:
    if args.file:
        text = Path(args.file).read_text()
    elif args.task:
        text = " ".join(args.task)
    elif not sys.stdin.isatty():
        text = sys.stdin.read()
    else:
        raise SystemExit("no task text (argument, -f FILE, or stdin)")
    if not text.strip():
        raise SystemExit("empty task")
    return text


def clip(s: str, n: int) -> str:
    s = " ".join(s.split())
    return s if len(s) <= n else s[: n - 1] + "…"


def describe_tool(name: str, a: dict[str, Any]) -> str:
    for key in ("command", "path", "pattern", "query", "url"):
        if isinstance(a.get(key), str):
            return f"{name}: {clip(a[key], 160)}"
    return f"{name}: {clip(json.dumps(a, ensure_ascii=False), 160)}"


class Log:
    def __init__(self, path: Path, echo: bool):
        self.f = path.open("a", buffering=1)
        self.echo = echo
        self.t0 = time.monotonic()

    def __call__(self, line: str) -> None:
        stamp = time.strftime("%H:%M:%S")
        out = f"{stamp} {line}"
        self.f.write(out + "\n")
        if self.echo:
            print(out, file=sys.stderr, flush=True)


# ----------------------------------------------------------------- one omp round

def omp_round(meta: dict[str, Any], message: str, first: bool, log: Log,
              timeout: float) -> dict[str, Any]:
    """Run one prompt through omp in the job's session; return round stats."""
    jd = job_dir(meta["name"])
    argv = [shutil.which("omp") or "omp", "-p", "--mode", "json",
            "--cwd", meta["workdir"], "--session-dir", str(jd / "session"),
            "--append-system-prompt", CONTRACT]
    if meta.get("session_id"):
        argv += ["--session-id" if first else "--resume", meta["session_id"]]
    elif not first:  # Jobs created before session IDs were recorded.
        argv.append("--continue")
    for flag in ("model", "thinking", "tools", "max_time", "max_cost", "approval_mode"):
        if meta.get(flag):
            argv += [f"--{flag.replace('_', '-')}", str(meta[flag])]
    for d in meta.get("add_dirs", []):
        argv += ["--add-dir", d]
    for flag in ("no_lsp", "no_tools", "wait_async"):
        if meta.get(flag):
            argv.append("--" + flag.replace("_", "-"))
    argv += meta.get("extra", [])

    proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, start_new_session=True)
    err_tail: deque[str] = deque(maxlen=20)
    reader = threading.Thread(target=lambda: err_tail.extend(proc.stderr), daemon=True)
    reader.start()
    killed = threading.Event()

    def kill_round() -> None:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            return
        killed.set()

    timer = threading.Timer(timeout, kill_round) if timeout > 0 else None
    if timer:
        timer.start()
    try:
        with proc.stdin:
            proc.stdin.write(message)
    except BrokenPipeError:
        pass  # Startup failure; collect the exit status and stderr below.

    tools: Counter[str] = Counter()
    tool_errors = 0
    touched: list[str] = []
    answer = FinalAnswer()
    usage = {"input": 0, "output": 0, "cacheRead": 0, "totalTokens": 0, "cost": 0.0}
    model = None
    with (jd / "events.jsonl").open("a") as raw:
        for line in proc.stdout:
            if not line.startswith("{"):
                continue
            raw.write(line)
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue
            answer.observe(e)
            t = e.get("type")
            if t == "tool_execution_start":
                name, a = e.get("toolName", "?"), e.get("args") or {}
                tools[name] += 1
                if name in ("edit", "write") and isinstance(a.get("path"), str):
                    if a["path"] not in touched:
                        touched.append(a["path"])
                log(describe_tool(name, a))
            elif t == "tool_execution_end" and e.get("isError"):
                tool_errors += 1
                content = (e.get("result") or {}).get("content") or [{}]
                log(f"  ! {e.get('toolName')} error: {clip(content[0].get('text', ''), 200)}")
            elif t == "message_end":
                m = e.get("message") or {}
                if m.get("role") == "assistant":
                    u = m.get("usage") or {}
                    for k in ("input", "output", "cacheRead", "totalTokens"):
                        usage[k] += u.get(k) or 0
                    usage["cost"] += (u.get("cost") or {}).get("total") or 0
                    model = f"{m.get('provider')}/{m.get('model')}"
            elif t in ("auto_retry_start", "auto_compaction_start"):
                log(f"  ~ {t}")
    code = proc.wait()
    if timer:
        timer.cancel()
    reader.join()
    final_text = answer.text if code == 0 and not killed.is_set() else ""
    stats = {"exit_code": code, "timed_out": killed.is_set(), "model": model,
             "tools": dict(tools), "tool_errors": tool_errors, "touched": touched,
             "usage": usage, "text": final_text}
    if code != 0 or not final_text:
        stats["stderr_tail"] = ("".join(err_tail).strip() or answer.message.get("errorMessage")
                                or (f"omp exited {code}" if code else "no terminal assistant text"))
    log(f"omp round done: exit={code}{' TIMEOUT' if killed.is_set() else ''} "
        f"tools={sum(tools.values())} tokens={usage['totalTokens']}")
    return stats


def run_check(meta: dict[str, Any], cmd: str, log: Log, timeout: float) -> dict[str, Any]:
    log(f"check: {cmd}")
    t0 = time.monotonic()
    try:
        p = sh(cmd, meta["workdir"], timeout=timeout)
        code, out = p.returncode, (p.stdout + p.stderr)
    except subprocess.TimeoutExpired as exc:
        code, out = 124, f"{exc.stdout or ''}{exc.stderr or ''}\n[check timed out after {timeout:g}s]"
        if isinstance(out, bytes):
            out = out.decode("utf-8", "replace")
    secs = round(time.monotonic() - t0, 1)
    log(f"check {'PASS' if code == 0 else f'FAIL (exit {code})'} in {secs}s")
    return {"cmd": cmd, "exit_code": code, "seconds": secs, "tail": out[-6000:]}


def changes(meta: dict[str, Any]) -> dict[str, Any]:
    wd = Path(meta["workdir"])
    if not meta.get("base"):
        return {}
    stat = sh(["git", "diff", "--stat", meta["base"]], wd).stdout.strip()
    untracked = sh(["git", "ls-files", "-z", "--others", "--exclude-standard"], wd).stdout.split("\0")[:-1]
    head = sh(["git", "rev-parse", "HEAD"], wd).stdout.strip()
    commits = sh(["git", "log", "--oneline", f"{meta['base']}..HEAD"], wd).stdout.strip()
    return {"diff_stat": stat, "untracked": untracked, "head": head,
            "commits": commits.splitlines() if commits else []}


# ----------------------------------------------------------------- driver

def drive(meta: dict[str, Any], message: str, first: bool, args: argparse.Namespace) -> int:
    jd = job_dir(meta["name"])
    (jd / "pid").write_text(str(os.getpid()))
    try:
        (jd / "result.json").unlink(missing_ok=True)
        return run_rounds(meta, message, first, args)
    finally:
        (jd / "pid").unlink(missing_ok=True)


def run_rounds(meta: dict[str, Any], message: str, first: bool, args: argparse.Namespace) -> int:
    jd = job_dir(meta["name"])
    log = Log(jd / "log.txt", echo=not args.quiet)
    log(f"=== {'run' if first else 'send'} ({clip(message, 100)})")
    check = args.check if args.check is not None else meta.get("check")
    started = time.monotonic()
    rounds: list[dict[str, Any]] = []
    checks: list[dict[str, Any]] = []
    msg = message
    for attempt in range(args.fix_rounds + 1):
        r = omp_round(meta, msg, first and attempt == 0, log, args.timeout)
        rounds.append(r)
        if r["exit_code"] != 0 or not r["text"] or not check:
            break
        c = run_check(meta, check, log, args.check_timeout)
        checks.append(c)
        if c["exit_code"] == 0 or attempt == args.fix_rounds:
            break
        msg = (f"The verification command failed (exit {c['exit_code']}):\n\n    {check}\n\n"
               f"Last part of its output:\n```\n{c['tail'][-4000:]}\n```\n"
               "Fix the cause (not the check), re-run it yourself, and report again in the same shape.")
    last = rounds[-1]
    usage: Counter[str] = Counter()
    tools: Counter[str] = Counter()
    for r in rounds:
        usage.update({k: v for k, v in r["usage"].items()})
        tools.update(r["tools"])
    ok = last["exit_code"] == 0 and bool(last["text"]) and (not checks or checks[-1]["exit_code"] == 0)
    result = {
        "job": meta["name"], "ok": ok, "workdir": meta["workdir"], "branch": meta.get("branch"),
        "rounds": len(rounds), "model": last.get("model"),
        "duration_s": round(time.monotonic() - started, 1),
        "usage": dict(usage), "tools": dict(tools),
        "tool_errors": sum(r["tool_errors"] for r in rounds),
        "touched": sorted({p for r in rounds for p in r["touched"]}),
        "checks": [{k: v for k, v in c.items() if k != "tail"} for c in checks],
        "check_tail": checks[-1]["tail"][-3000:] if checks and checks[-1]["exit_code"] else None,
        "changes": changes(meta),
        "text": last["text"],
        "exit_code": last["exit_code"],
        "error": None if ok else ("timeout" if last["timed_out"] else
                                  last.get("stderr_tail") or "check failed"),
    }
    save_json(jd / "result.json", result)
    log(f"=== {'OK' if ok else 'FAILED'} in {result['duration_s']}s, {len(rounds)} round(s)")
    emit(result, args.json)
    return 0 if ok else 1


def emit(result: dict[str, Any], as_json: bool) -> None:
    if as_json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return
    u = result.get("usage") or {}
    print(f"# omp job `{result['job']}`: {'OK' if result['ok'] else 'FAILED'}")
    print(f"workdir: {result['workdir']}" + (f"  (branch {result['branch']})" if result.get("branch") else ""))
    print(f"model: {result.get('model')}  rounds: {result['rounds']}  time: {result['duration_s']}s  "
          f"tokens: {u.get('totalTokens', 0)}  cost: {u.get('cost', 0):.4f}")
    print(f"tools: {result['tools']}  tool errors: {result['tool_errors']}")
    for c in result["checks"]:
        print(f"check: `{c['cmd']}` -> exit {c['exit_code']} ({c['seconds']}s)")
    ch = result.get("changes") or {}
    if ch.get("diff_stat") or ch.get("untracked") or ch.get("commits"):
        print("changes vs base:")
        if ch.get("commits"):
            print("  commits: " + "; ".join(ch["commits"]))
        if ch.get("diff_stat"):
            print("  " + ch["diff_stat"].replace("\n", "\n  "))
        if ch.get("untracked"):
            print("  untracked: " + " ".join(ch["untracked"]))
    if result.get("error"):
        print(f"error: {clip(result['error'], 1500)}")
    if result.get("check_tail"):
        print("last check output:\n" + result["check_tail"][-1500:])
    print("\n" + (result.get("text") or "(no final answer)"))


# ----------------------------------------------------------------- commands

def cmd_run(args: argparse.Namespace) -> int:
    jd = job_dir(args.job)
    if (jd / "meta.json").exists():
        raise SystemExit(f"job {args.job!r} exists; use `send`, or `drop` it first")
    task = read_task(args)
    cwd = Path(args.cwd or os.getcwd()).resolve()
    if not cwd.is_dir():
        raise SystemExit(f"not a directory: {cwd}")
    if args.worktree and not is_git(cwd):
        raise SystemExit("--worktree needs --cwd inside a git repository")
    try:
        jd.mkdir(parents=True, mode=0o700)
    except FileExistsError:
        raise SystemExit(f"job directory already exists: {jd}") from None
    try:
        with exclusive_job(args.job):
            return start_job(args, cwd, jd, task)
    finally:
        if jd.exists() and not (jd / "meta.json").exists() and not any(jd.iterdir()):
            jd.rmdir()


def start_job(args: argparse.Namespace, cwd: Path, jd: Path, task: str) -> int:
    meta: dict[str, Any] = {
        "session_id": str(uuid.uuid4()), "wait_async": True, "max_cost": args.max_cost,
        "no_tools": args.no_tools,
        "name": args.job, "created": time.strftime("%Y-%m-%d %H:%M:%S"), "origin": str(cwd),
        "workdir": str(cwd), "branch": None, "base": None,
        "model": args.model, "thinking": args.thinking, "tools": args.tools,
        "max_time": args.max_time, "approval_mode": args.approval_mode,
        "add_dirs": [str(Path(d).resolve()) for d in args.add_dir or []],
        "no_lsp": args.no_lsp, "check": args.check, "extra": args.extra or [],
    }
    if is_git(cwd):
        meta["base"] = git(cwd, "rev-parse", "HEAD")
        if args.worktree:
            branch = f"omp/{args.job}"
            wt = jd / "wt"
            git(cwd, "worktree", "add", "-b", branch, str(wt), meta["base"])
            meta["workdir"], meta["branch"] = str(wt), branch
            meta["repo"] = git(cwd, "rev-parse", "--show-toplevel")
    if args.cmd == "spawn":
        meta.update(live=True, idle_timeout=args.idle_timeout, timeout=args.timeout)
    save_json(jd / "meta.json", meta)
    (jd / "task.md").write_text(task)
    if meta.get("live"):
        return omp_live.client(jd, args, task)
    return drive(meta, task, True, args)


def cmd_send(args: argparse.Namespace) -> int:
    meta = load_meta(args.job)
    if meta.get("live"):
        if args.check is not None or args.fix_rounds is not None or args.check_timeout is not None or args.timeout is not None:
            raise SystemExit("live jobs use the timeout set at spawn; --check and retries are for run jobs")
        return omp_live.client(job_dir(args.job), args, read_task(args))
    batch_defaults(args)
    if args.check is not None:
        meta["check"] = args.check
        save_json(job_dir(args.job) / "meta.json", meta)
    return drive(meta, read_task(args), False, args)


def cmd_list(args: argparse.Namespace) -> int:
    if not JOBS.exists():
        return 0
    for jd in sorted(JOBS.iterdir()):
        if not (jd / "meta.json").exists():
            continue
        meta = json.loads((jd / "meta.json").read_text())
        state = "?"
        if meta.get("live"):
            state = omp_live.snapshot(jd)["status"]
        elif (jd / "pid").exists():
            pid = int((jd / "pid").read_text())
            state = "running" if Path(f"/proc/{pid}").exists() or _alive(pid) else "dead"
        elif (jd / "result.json").exists():
            state = "ok" if json.loads((jd / "result.json").read_text())["ok"] else "failed"
        print(f"{jd.name:24} {state:8} {meta['created']}  {meta['workdir']}")
    return 0


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def cmd_show(args: argparse.Namespace) -> int:
    jd = job_dir(args.job)
    meta = load_meta(args.job)
    if meta.get("live"):
        print(json.dumps(omp_live.snapshot(jd), ensure_ascii=False))
    elif (jd / "result.json").exists() and not (jd / "pid").exists():
        emit(json.loads((jd / "result.json").read_text()), args.json)
    else:
        print(f"job {args.job!r} is running (or never finished)")
    if args.log:
        lines = (jd / "log.txt").read_text().splitlines() if (jd / "log.txt").exists() else []
        print("\n--- log ---\n" + "\n".join(lines[-args.log:]))
    return 0


def cmd_drop(args: argparse.Namespace) -> int:
    jd = job_dir(args.job)
    meta = load_meta(args.job)
    if meta.get("live") and omp_live.is_online(jd):
        raise SystemExit("live worker still online; wait and park it before drop")
    if meta.get("branch"):
        repo, branch = meta["repo"], meta["branch"]
        wt = jd / "wt"
        if wt.exists():
            if git(wt, "branch", "--show-current") != branch:
                raise SystemExit("worktree branch changed; review it before dropping the job")
            if git(wt, "status", "--porcelain", "--untracked-files=normal"):
                raise SystemExit("dirty worktree; preserve your changes before dropping the job")
        if not args.keep_branch and sh(["git", "merge-base", "--is-ancestor", branch, "HEAD"], repo).returncode:
            raise SystemExit(f"{branch} not merged into HEAD; merge first or use --keep-branch")
        if wt.exists():
            git(repo, "worktree", "remove", str(wt))
        if not args.keep_branch:
            git(repo, "branch", "-d", branch)
    shutil.rmtree(jd)
    print(f"dropped {args.job}" + (f" (branch {meta['branch']} kept)" if meta.get("branch") and args.keep_branch else ""))
    return 0


def batch_defaults(args: argparse.Namespace) -> None:
    if args.fix_rounds is None:
        args.fix_rounds = 2
    if args.check_timeout is None:
        args.check_timeout = 1800
    if args.timeout is None:
        args.timeout = 3600


def cmd_live(args: argparse.Namespace) -> int:
    jd = job_dir(args.job)
    if not load_meta(args.job).get("live"):
        raise SystemExit("this is a blocking run job; use spawn for live IPC")
    task = read_task(args) if args.cmd in ("reply", "follow-up") else None
    return omp_live.client(jd, args, task)


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(description="Named, resumable omp coding jobs.",
                                formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)

    def message(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("task", nargs="*", help="Task text (or -f FILE, or stdin)")
        sp.add_argument("-f", "--file", help="Read the task from a file")

    def batch(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--check", help="Trusted verification command for blocking jobs")
        sp.add_argument("--fix-rounds", type=int, help="Check-failure retries (default 2)")
        sp.add_argument("--check-timeout", type=float, help="Check timeout in seconds (default 1800)")
        sp.add_argument("--quiet", action="store_true", help="Do not echo the log to stderr")

    for cmd, help_text in (("spawn", "Start a reusable asynchronous agent"),
                           ("run", "Run a blocking batch job"), ("send", "Steer or resume a job")):
        r = sub.add_parser(cmd, help=help_text)
        r.add_argument("--job", required=True)
        message(r)
        r.add_argument("--json", action="store_true", help="JSON output (automatic for live jobs)")
        r.add_argument("--timeout", type=float, help="Per-turn wall timeout in seconds (default 3600)")
        if cmd != "spawn":
            batch(r)
        if cmd == "send":
            r.set_defaults(fn=cmd_send)
            continue
        if cmd == "spawn":
            r.add_argument("--idle-timeout", type=float, default=420, help="Park after N idle seconds (default 420; 0 immediately)")
            r.set_defaults(check=None)
        else:
            r.add_argument("--max-time", help="omp session bound per round, e.g. 30m")
        r.add_argument("--cwd", help="Workspace (default: current directory)")
        r.add_argument("--worktree", action="store_true", help="Work in a git worktree on branch omp/JOB")
        r.add_argument("--model")
        r.add_argument("--thinking")
        r.add_argument("--tools", help="Comma-separated omp tool selection")
        r.add_argument("--no-tools", action="store_true", help="Only built-ins named by --tools")
        r.add_argument("--max-cost", help="omp session spend cap in USD")
        r.add_argument("--approval-mode", choices=("always-ask", "always-ask-cached", "write", "yolo"))
        r.add_argument("--add-dir", action="append", help="Extra workspace dir (repeatable)")
        r.add_argument("--no-lsp", action="store_true")
        r.add_argument("--extra", nargs=argparse.REMAINDER, help="Raw omp flags (must be last)")
        r.set_defaults(fn=cmd_run)

    for cmd in ("follow-up", "reply", "wait", "abort", "status", "park"):
        sp = sub.add_parser(cmd)
        sp.add_argument("--job", required=True)
        if cmd in ("follow-up", "reply"):
            message(sp)
        if cmd == "wait":
            sp.add_argument("--timeout", type=float, help="Only bound this wait, not the agent")
            sp.add_argument("--stream", action="store_true", help="Show live progress on stderr")
            sp.add_argument("--turn", type=int, help="Wait for a specific receipt")
        sp.set_defaults(fn=cmd_live)

    sub.add_parser("list", help="List jobs").set_defaults(fn=cmd_list)
    sh_ = sub.add_parser("show", help="Show a job's last result")
    sh_.add_argument("--job", required=True)
    sh_.add_argument("--log", type=int, default=0, help="Also print the last N log lines")
    sh_.add_argument("--json", action="store_true")
    sh_.set_defaults(fn=cmd_show)
    d = sub.add_parser("drop", help="Delete a job and its worktree/branch")
    d.add_argument("--job", required=True)
    d.add_argument("--keep-branch", action="store_true")
    d.set_defaults(fn=cmd_drop)

    args = p.parse_args(argv)
    if getattr(args, "fix_rounds", None) is not None and args.fix_rounds < 0:
        p.error("--fix-rounds must be nonnegative")
    if args.cmd == "run":
        batch_defaults(args)
    if args.cmd == "spawn":
        args.max_time = None
        if args.timeout is None:
            args.timeout = 3600
        if not 0 < args.timeout < float("inf") or not 0 <= args.idle_timeout < float("inf"):
            p.error("live timeout must be positive and idle timeout nonnegative")
    if args.cmd == "wait":
        if args.timeout is not None and not 0 < args.timeout < float("inf"):
            p.error("wait timeout must be positive")
    elif args.cmd in ("send", "drop", "follow-up", "reply", "abort", "park"):
        with exclusive_job(args.job):
            return args.fn(args)
    return args.fn(args)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
