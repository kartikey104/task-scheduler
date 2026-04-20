#!/usr/bin/env python3
"""
Loads JSON task definitions from a directory and runs shell commands on a schedule.

Task file shape (same for every file):
{
  "id": "optional-stable-id; defaults to filename without .json",
  "name": "human label for logs",
  "enabled": true,
  "command": ["argv0", "arg1", ...] | "shell string",
  "schedule": {
    "type": "cron",
    "expression": "*/5 * * * *"
  }
}
or
  "schedule": { "type": "interval", "seconds": 60 }

State (last run times) is persisted so restarts do not replay missed work in a burst.
"""

from __future__ import annotations

import argparse
import json
import logging
import shlex
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping

from croniter import croniter

LOG = logging.getLogger("task-scheduler")


@dataclass(frozen=True)
class Task:
    task_id: str
    name: str
    command: str | list[str]
    schedule: Mapping[str, Any]
    source_path: Path
    enabled: bool = True


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _command_needs_shell(command: str) -> bool:
    """
    Heuristic: only use shell=True when the command string contains shell syntax.

    If this returns False, the command string will be split into argv and run without a shell.
    """
    shell_chars = set("|&;><()$`\\\n*?[]{}~")
    return any(ch in shell_chars for ch in command)


def load_task_file(path: Path) -> Task | None:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        LOG.error("skip %s: invalid json (%s)", path, exc)
        return None

    if not isinstance(raw, dict):
        LOG.error("skip %s: root must be an object", path)
        return None

    enabled = raw.get("enabled", True)
    if not isinstance(enabled, bool):
        LOG.error("skip %s: enabled must be boolean", path)
        return None

    task_id = raw.get("id")
    if task_id is not None and not isinstance(task_id, str):
        LOG.error("skip %s: id must be a string", path)
        return None
    if not task_id:
        task_id = path.stem

    name = raw.get("name", task_id)
    if not isinstance(name, str):
        LOG.error("skip %s: name must be a string", path)
        return None

    command = raw.get("command")
    if isinstance(command, str):
        if _command_needs_shell(command):
            command = command
        else:
            argv = shlex.split(command)
            if not argv:
                LOG.error("skip %s: command string must not be empty", path)
                return None
            command = argv
    elif isinstance(command, list) and all(isinstance(x, str) for x in command):
        pass
    else:
        LOG.error("skip %s: command must be a string or list of strings", path)
        return None

    schedule = raw.get("schedule")
    if not isinstance(schedule, dict):
        LOG.error("skip %s: schedule must be an object", path)
        return None

    stype = schedule.get("type")
    if stype == "cron":
        expr = schedule.get("expression")
        if not isinstance(expr, str) or not expr.strip():
            LOG.error("skip %s: cron schedule needs non-empty expression", path)
            return None
    elif stype == "interval":
        sec = schedule.get("seconds")
        if not isinstance(sec, int) or sec <= 0:
            LOG.error("skip %s: interval schedule needs positive integer seconds", path)
            return None
    else:
        LOG.error("skip %s: schedule.type must be 'cron' or 'interval'", path)
        return None

    return Task(
        task_id=task_id,
        name=name,
        command=command,
        schedule=schedule,
        source_path=path,
        enabled=enabled,
    )


def discover_tasks(tasks_dir: Path) -> dict[str, Task]:
    out: dict[str, Task] = {}
    if not tasks_dir.is_dir():
        LOG.warning("tasks directory does not exist: %s", tasks_dir)
        return out

    for path in sorted(tasks_dir.glob("*.json")):
        task = load_task_file(path)
        if task is None:
            continue
        if not task.enabled:
            LOG.info("disabled task skipped: %s (%s)", task.task_id, path)
            continue
        if task.task_id in out:
            LOG.error("duplicate task id %r (%s wins); skipping %s", task.task_id, out[task.task_id].source_path, path)
            continue
        out[task.task_id] = task
    return out


def load_state(path: Path) -> dict[str, str]:
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        LOG.warning("could not read state file %s (%s); starting fresh", path, exc)
        return {}
    if not isinstance(raw, dict):
        return {}
    last: dict[str, str] = {}
    for k, v in raw.items():
        if isinstance(k, str) and isinstance(v, str):
            last[k] = v
    return last


def save_state(path: Path, last_run_iso: dict[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(last_run_iso, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp.replace(path)


def parse_last_run(task_id: str, last_run_iso: dict[str, str]) -> datetime | None:
    s = last_run_iso.get(task_id)
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        LOG.warning("bad last_run timestamp for %s: %r", task_id, s)
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def next_due_at(task: Task, last_run: datetime | None, now: datetime) -> datetime:
    stype = task.schedule["type"]
    if stype == "interval":
        seconds: int = int(task.schedule["seconds"])
        if last_run is None:
            return now
        return last_run + timedelta(seconds=seconds)

    expr: str = str(task.schedule["expression"])
    # NOTE: "due" for cron is handled in the main loop by comparing last_run
    # against the most recent scheduled time (get_prev). Returning get_next(now)
    # here is misleading for first-run scenarios, so we keep this as a fallback.
    base = last_run if last_run is not None else now
    return croniter(expr, base).get_next(datetime)


def run_command(task: Task) -> int:
    cmd = task.command
    shell = isinstance(cmd, str)
    LOG.info("running %s (%s): %s", task.task_id, task.name, cmd if shell else " ".join(cmd))
    proc = subprocess.run(
        cmd,
        shell=shell,
        cwd=None,
        check=False,
    )
    if proc.returncode != 0:
        LOG.error("task %s exited with code %s", task.task_id, proc.returncode)
    return proc.returncode


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run JSON-defined scheduled tasks from a directory.")
    parser.add_argument(
        "--tasks-dir",
        type=Path,
        default=Path("tasks"),
        help="Directory containing *.json task definitions (default: ./tasks)",
    )
    parser.add_argument(
        "--state-file",
        type=Path,
        default=Path(".task-scheduler-state.json"),
        help="Path to persist last-run timestamps (default: ./.task-scheduler-state.json)",
    )
    parser.add_argument(
        "--poll-seconds",
        type=float,
        default=1.0,
        help="How often to wake and evaluate schedules (default: 1)",
    )
    parser.add_argument(
        "--reload-seconds",
        type=float,
        default=30.0,
        help="How often to rescan the tasks directory (default: 30)",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Debug logging",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )

    tasks_dir: Path = args.tasks_dir
    state_path: Path = args.state_file
    poll = max(0.1, float(args.poll_seconds))
    reload_every = max(1.0, float(args.reload_seconds))

    last_run_iso = load_state(state_path)
    tasks = discover_tasks(tasks_dir)
    last_scan = time.monotonic()

    LOG.info("loaded %s task(s) from %s", len(tasks), tasks_dir.resolve())

    try:
        while True:
            now = utc_now()
            changed = False

            if time.monotonic() - last_scan >= reload_every:
                tasks = discover_tasks(tasks_dir)
                last_scan = time.monotonic()
                LOG.debug("rescanned tasks: %s active", len(tasks))

            for task in tasks.values():
                last_run = parse_last_run(task.task_id, last_run_iso)
                if task.schedule.get("type") == "cron":
                    expr = str(task.schedule["expression"])
                    scheduled_at = croniter(expr, now).get_prev(datetime)
                    is_due = last_run is None or last_run < scheduled_at
                    if is_due:
                        run_command(task)
                        last_run_iso[task.task_id] = now.isoformat()
                        changed = True
                    continue

                due_at = next_due_at(task, last_run, now)
                is_due = now >= due_at
                if is_due:
                    run_command(task)
                    last_run_iso[task.task_id] = now.isoformat()
                    changed = True

            if changed:
                save_state(state_path, last_run_iso)

            time.sleep(poll)
    except KeyboardInterrupt:
        LOG.info("stopped")
        return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
