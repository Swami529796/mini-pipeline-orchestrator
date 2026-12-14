"""Mini Pipeline Orchestrator: run a chain of data scripts in the right order, and only what is needed.

A small, dependency-aware task runner for a team that runs its morning reporting chain
(download, clean, load, build reports, email) from a batch file or by hand. Pure Python:
the standard library plus pyyaml and jinja2. No Airflow, no server, no scheduler daemon.

    Define     tasks in a YAML file: a Python function (module:function) or a shell command,
               dependencies, input and output files, retries with backoff, timeout, run conditions
    Validate   the definition before anything runs: unknown fields, duplicate names,
               missing dependencies, dependency cycles (with the cycle path)
    Run        in dependency order; tasks whose dependencies are done run side by side up to a limit;
               a failed task skips everything downstream while independent branches carry on
    Skip       tasks that are up to date: outputs newer than inputs and the task definition
               unchanged (like make); --force, --from and --resume re-run part of the graph
    Record     every run, task and attempt in a SQLite history database
    Report     a console tree with timings, an HTML run report with a timeline,
               the graph as a mermaid diagram, and a Gantt chart of any run

Usage:
    python orchestrator.py                              # run pipeline.yaml (only what is out of date)
    python orchestrator.py run --dry-run                # print the plan, run nothing
    python orchestrator.py run --resume                 # after a failure: re-run what failed and what depends on it
    python orchestrator.py run --force transform        # re-run one task and everything downstream of it
    python orchestrator.py run --from validate_orders   # same as --force for the task and all its descendants
    python orchestrator.py validate                     # check the YAML only
    python orchestrator.py history                      # recent runs
    python orchestrator.py status                       # last state of each task
    python orchestrator.py graph                        # the pipeline as a mermaid diagram
    python orchestrator.py chart --run 1 --out images/run_gantt.png
    python orchestrator.py report --run 3               # rebuild the HTML report of a run

Author : Swaminathan Narayanan
Repo   : https://github.com/Swami529796/mini-pipeline-orchestrator
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import difflib
import glob
import hashlib
import heapq
import importlib
import inspect
import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
DEFAULT_PIPELINE = "pipeline.yaml"
TEMPLATE_DIR = HERE / "templates"

PIPELINE_FIELDS = {"pipeline", "description", "max_parallel", "history_db", "report_dir", "defaults", "tasks"}
TASK_FIELDS = {"name", "description", "call", "shell", "params", "depends_on", "inputs", "outputs",
               "retries", "retry_delay", "backoff", "timeout", "run_if"}
DEFAULT_FIELDS = {"retries", "retry_delay", "backoff", "timeout"}
RUN_IF_FIELDS = {"file_exists", "env", "weekdays"}
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
CALL_PATTERN = re.compile(r"^[A-Za-z_][\w.]*:[A-Za-z_]\w*$")
ERROR_TAIL_LINES = 8

# Task statuses
SUCCESS, FAILED, UPSTREAM_FAILED = "success", "failed", "upstream_failed"
UP_TO_DATE, CONDITION_FALSE = "up_to_date", "condition_false"
SATISFIED = {SUCCESS, UP_TO_DATE, CONDITION_FALSE}          # downstream tasks may go ahead
LABEL = {SUCCESS: "OK", FAILED: "FAILED", UPSTREAM_FAILED: "SKIPPED",
         UP_TO_DATE: "UP TO DATE", CONDITION_FALSE: "NOT DUE", "run": "WILL RUN"}

_print_lock = threading.Lock()


class PipelineError(Exception):
    """The pipeline definition (or a command-line choice) is not usable. Holds every problem found."""

    def __init__(self, problems: list[str]):
        self.problems = problems
        super().__init__("\n".join(problems))


# ====================================================================== definition
@dataclass
class Task:
    name: str
    call: str | None = None                       # "module:function"
    shell: str | None = None                      # a shell command
    params: dict = field(default_factory=dict)
    depends_on: list[str] = field(default_factory=list)
    inputs: dict[str, str] = field(default_factory=dict)    # label -> path or glob, relative to the YAML file
    outputs: dict[str, str] = field(default_factory=dict)
    retries: int = 0
    retry_delay: float = 1.0
    backoff: float = 2.0
    timeout: float | None = None
    run_if: dict = field(default_factory=dict)
    description: str = ""

    @property
    def kind(self) -> str:
        return "python" if self.call else "shell"

    @property
    def command(self) -> str:
        return self.call or self.shell or ""

    def definition_hash(self) -> str:
        """Fingerprint of everything that decides what the task produces.

        Retries, timeout and description are left out on purpose: changing them does not change the output.
        """
        payload = {"call": self.call, "shell": self.shell, "params": self.params,
                   "inputs": self.inputs, "outputs": self.outputs}
        return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()[:16]


@dataclass
class Pipeline:
    name: str
    tasks: dict[str, Task]
    order: list[str]                              # topological order
    base_dir: Path
    max_parallel: int = 4
    history_db: Path = Path("output/history.db")
    report_dir: Path = Path("output/runs")
    description: str = ""

    def children(self) -> dict[str, list[str]]:
        kids: dict[str, list[str]] = {name: [] for name in self.tasks}
        for name in self.order:
            for dep in self.tasks[name].depends_on:
                kids[dep].append(name)
        return kids

    def downstream(self, names) -> set[str]:
        """The given tasks plus everything that depends on them, directly or not."""
        kids, found, todo = self.children(), set(names), list(names)
        while todo:
            for child in kids[todo.pop()]:
                if child not in found:
                    found.add(child)
                    todo.append(child)
        return found

    def stages(self) -> list[list[str]]:
        """Group tasks by depth: stage 1 needs nothing, stage 2 needs only stage 1, and so on."""
        level: dict[str, int] = {}
        for name in self.order:
            level[name] = 1 + max((level[d] for d in self.tasks[name].depends_on), default=0)
        groups: dict[int, list[str]] = {}
        for name in self.order:
            groups.setdefault(level[name], []).append(name)
        return [groups[k] for k in sorted(groups)]


def _as_paths(value, where: str, problems: list[str]) -> dict[str, str]:
    """inputs / outputs may be one path, a list of paths, or a mapping label -> path."""
    if value is None:
        return {}
    if isinstance(value, str):
        value = [value]
    if isinstance(value, list):
        if not all(isinstance(v, str) and v for v in value):
            problems.append(f"{where} must be a list of file paths")
            return {}
        return {v: v for v in value}
    if isinstance(value, dict):
        if not all(isinstance(v, str) and v for v in value.values()):
            problems.append(f"{where} must map labels to file paths")
            return {}
        return {str(k): v for k, v in value.items()}
    problems.append(f"{where} must be a path, a list of paths or a mapping")
    return {}


def _unknown(keys, allowed: set[str], where: str, problems: list[str]) -> None:
    for key in keys:
        if key not in allowed:
            hint = difflib.get_close_matches(str(key), sorted(allowed), n=1)
            problems.append(f"{where}: unknown field '{key}'" + (f" (did you mean '{hint[0]}'?)" if hint else ""))


def _number(value, where: str, problems: list[str], *, minimum: float, integer=False, allow_none=False):
    if value is None and allow_none:
        return None
    ok_type = isinstance(value, int) if integer else isinstance(value, (int, float))
    if isinstance(value, bool) or not ok_type or value < minimum:
        kind = "a whole number" if integer else "a number"
        problems.append(f"{where} must be {kind} of at least {minimum}, got {value!r}")
        return None
    return value


def find_cycle(depends_on: dict[str, list[str]]) -> list[str] | None:
    """Return one dependency cycle as a path in run order (a -> b -> a), or None."""
    WHITE, GREY, BLACK = 0, 1, 2
    colour = {name: WHITE for name in depends_on}
    stack: list[str] = []

    def visit(name: str) -> list[str] | None:
        colour[name] = GREY
        stack.append(name)
        for dep in depends_on[name]:
            if dep not in colour:
                continue                          # reported separately as a missing dependency
            if colour[dep] == GREY:              # back edge: the cycle is the stack from dep to here
                loop = stack[stack.index(dep):] + [dep]
                return list(reversed(loop))      # reverse so that arrows read "runs before"
            if colour[dep] == WHITE:
                found = visit(dep)
                if found:
                    return found
        stack.pop()
        colour[name] = BLACK
        return None

    for name in depends_on:
        if colour[name] == WHITE:
            found = visit(name)
            if found:
                return found
    return None


def topological_order(depends_on: dict[str, list[str]]) -> list[str]:
    """Kahn's algorithm. Ties are broken by the order tasks appear in the file, so the order is stable."""
    position = {name: i for i, name in enumerate(depends_on)}
    waiting = {name: len(set(deps)) for name, deps in depends_on.items()}
    kids: dict[str, list[str]] = {name: [] for name in depends_on}
    for name, deps in depends_on.items():
        for dep in set(deps):
            kids[dep].append(name)
    ready = [(position[n], n) for n, count in waiting.items() if count == 0]
    heapq.heapify(ready)
    order = []
    while ready:
        _, name = heapq.heappop(ready)
        order.append(name)
        for child in kids[name]:
            waiting[child] -= 1
            if waiting[child] == 0:
                heapq.heappush(ready, (position[child], child))
    if len(order) != len(depends_on):
        raise PipelineError(["dependency cycle (no valid order)"])
    return order


def parse_pipeline(data, base_dir: Path) -> Pipeline:
    """Turn the loaded YAML into a Pipeline, collecting every problem before giving up."""
    problems: list[str] = []
    if not isinstance(data, dict):
        raise PipelineError(["the file must be a mapping with at least a 'tasks' list"])
    _unknown(data, PIPELINE_FIELDS, "pipeline", problems)

    defaults = data.get("defaults") or {}
    if not isinstance(defaults, dict):
        problems.append("'defaults' must be a mapping")
        defaults = {}
    _unknown(defaults, DEFAULT_FIELDS, "defaults", problems)

    raw_tasks = data.get("tasks")
    if not isinstance(raw_tasks, list) or not raw_tasks:
        raise PipelineError(problems + ["'tasks' must be a non-empty list"])

    tasks: dict[str, Task] = {}
    for i, raw in enumerate(raw_tasks, start=1):
        if not isinstance(raw, dict) or not isinstance(raw.get("name"), str) or not raw.get("name"):
            problems.append(f"task #{i}: every task needs a 'name'")
            continue
        name = raw["name"]
        where = f"task '{name}'"
        if name in tasks:
            problems.append(f"duplicate task name '{name}' (task #{i})")
            continue
        _unknown(raw, TASK_FIELDS, where, problems)
        merged = {**defaults, **raw}

        call, shell = raw.get("call"), raw.get("shell")
        if bool(call) == bool(shell):
            problems.append(f"{where}: give exactly one of 'call' (module:function) or 'shell' (a command)")
        if call is not None and (not isinstance(call, str) or not CALL_PATTERN.match(call)):
            problems.append(f"{where}: 'call' must look like module:function, got {call!r}")
        if shell is not None and not isinstance(shell, str):
            problems.append(f"{where}: 'shell' must be a string")

        deps = raw.get("depends_on") or []
        if isinstance(deps, str):
            deps = [deps]
        if not isinstance(deps, list) or not all(isinstance(d, str) for d in deps):
            problems.append(f"{where}: 'depends_on' must be a list of task names")
            deps = []

        params = raw.get("params") or {}
        if not isinstance(params, dict):
            problems.append(f"{where}: 'params' must be a mapping")
            params = {}

        run_if = raw.get("run_if") or {}
        if not isinstance(run_if, dict):
            problems.append(f"{where}: 'run_if' must be a mapping")
            run_if = {}
        _unknown(run_if, RUN_IF_FIELDS, f"{where} run_if", problems)
        bad_days = [d for d in (run_if.get("weekdays") or []) if d not in WEEKDAYS]
        if bad_days:
            problems.append(f"{where}: unknown weekday(s) {bad_days}; use {', '.join(WEEKDAYS)}")

        tasks[name] = Task(
            name=name, call=call if isinstance(call, str) else None, shell=shell if isinstance(shell, str) else None,
            params=params, depends_on=list(dict.fromkeys(deps)),
            inputs=_as_paths(raw.get("inputs"), f"{where} inputs", problems),
            outputs=_as_paths(raw.get("outputs"), f"{where} outputs", problems),
            retries=_number(merged.get("retries", 0), f"{where} retries", problems, minimum=0, integer=True) or 0,
            retry_delay=_number(merged.get("retry_delay", 1.0), f"{where} retry_delay", problems, minimum=0) or 0,
            backoff=_number(merged.get("backoff", 2.0), f"{where} backoff", problems, minimum=1) or 1,
            timeout=_number(merged.get("timeout"), f"{where} timeout", problems, minimum=0.001, allow_none=True),
            run_if=run_if, description=str(raw.get("description") or ""),
        )

    for task in tasks.values():
        for dep in task.depends_on:
            if dep not in tasks:
                hint = difflib.get_close_matches(dep, list(tasks), n=1)
                problems.append(f"task '{task.name}' depends on '{dep}', which is not defined"
                                + (f" (did you mean '{hint[0]}'?)" if hint else ""))
    writers: dict[str, str] = {}
    for task in tasks.values():
        for path in task.outputs.values():
            key = os.path.normcase(os.path.normpath(path))
            if key in writers:
                problems.append(f"output '{path}' is written by both '{writers[key]}' and '{task.name}'")
            writers[key] = task.name

    cycle = find_cycle({n: t.depends_on for n, t in tasks.items()})
    if cycle:
        problems.append("dependency cycle: " + " -> ".join(cycle))
    if problems:
        raise PipelineError(problems)

    order = topological_order({n: t.depends_on for n, t in tasks.items()})
    max_parallel = _number(data.get("max_parallel", 4), "max_parallel", problems, minimum=1, integer=True)
    if problems:
        raise PipelineError(problems)
    return Pipeline(
        name=str(data.get("pipeline") or "pipeline"), description=str(data.get("description") or ""),
        tasks=tasks, order=order, base_dir=base_dir, max_parallel=max_parallel,
        history_db=base_dir / data.get("history_db", "output/history.db"),
        report_dir=base_dir / data.get("report_dir", "output/runs"),
    )


def load_pipeline(path) -> Pipeline:
    path = Path(path)
    if not path.exists():
        raise PipelineError([f"pipeline file not found: {path}"])
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as error:
        raise PipelineError([f"{path.name} is not valid YAML: {error}"]) from None
    return parse_pipeline(data, path.resolve().parent)


# ====================================================================== up-to-date checks
def expand(base_dir: Path, pattern: str) -> list[Path]:
    """A path, or every file matching a glob pattern such as data/raw/orders_*.csv."""
    if any(ch in pattern for ch in "*?["):
        return [base_dir / p for p in sorted(glob.glob(pattern, root_dir=base_dir))]
    return [base_dir / pattern]


def _rel(path: Path, base_dir: Path) -> str:
    try:
        return path.relative_to(base_dir).as_posix()
    except ValueError:
        return str(path)


def input_signature(task: Task, base_dir: Path) -> str:
    """The list of files the inputs currently match (as JSON), so a file added to or removed from a
    wildcard input (orders_*.csv) is noticed even when every remaining file is older than the output."""
    names = sorted(_rel(f, base_dir) for pattern in task.inputs.values() for f in expand(base_dir, pattern))
    return json.dumps(names)


def check_up_to_date(task: Task, state: dict | None, base_dir: Path) -> tuple[bool, str]:
    """make-style check: (True, reason) when the task can be skipped."""
    if not task.outputs:
        return False, "no outputs declared, so it always runs"
    if state is None:
        return False, "never run before"
    if state["def_hash"] != task.definition_hash():
        return False, "task definition changed"
    if state["last_status"] != SUCCESS:
        return False, f"last run {state['last_status']}"
    outputs = [base_dir / p for p in task.outputs.values()]
    missing = [p for p in outputs if not p.exists()]
    if missing:
        return False, f"output missing: {_rel(missing[0], base_dir)}"
    before, now = set(json.loads(state.get("inputs_sig") or "[]")), set(json.loads(input_signature(task, base_dir)))
    if now - before:
        return False, f"new input file: {sorted(now - before)[0]}"
    if before - now:
        return False, f"input file removed: {sorted(before - now)[0]}"
    oldest_output = min(p.stat().st_mtime for p in outputs)
    for pattern in task.inputs.values():
        files = expand(base_dir, pattern)
        if not files or not all(f.exists() for f in files):
            return False, f"input missing: {pattern}"
        newer = [f for f in files if f.stat().st_mtime > oldest_output]
        if newer:
            return False, f"input changed: {_rel(newer[0], base_dir)}"
    return True, "outputs newer than inputs"


def check_condition(run_if: dict, base_dir: Path, today: date | None = None) -> tuple[bool, str]:
    """run_if: file_exists (path or list), env (NAME or NAME=value), weekdays (Mon..Sun). All must hold."""
    files = run_if.get("file_exists") or []
    for path in [files] if isinstance(files, str) else files:
        if not expand(base_dir, path) or not all(p.exists() for p in expand(base_dir, path)):
            return False, f"condition not met: {path} does not exist"
    env = run_if.get("env")
    if env:
        name, _, wanted = str(env).partition("=")
        actual = os.environ.get(name, "")
        if (wanted and actual != wanted) or (not wanted and not actual):
            return False, f"condition not met: environment variable {env}"
    days = run_if.get("weekdays")
    if days:
        today = today or date.today()
        if WEEKDAYS[today.weekday()] not in days:
            return False, f"condition not met: runs only on {', '.join(days)} (today is {WEEKDAYS[today.weekday()]})"
    return True, ""


# ====================================================================== history database
SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline     TEXT NOT NULL,
    mode         TEXT NOT NULL,             -- run, resume of run N, force: ..., from: ...
    max_parallel INTEGER NOT NULL,
    started      REAL NOT NULL,             -- seconds since 1970 (time.time())
    ended        REAL,
    duration_s   REAL,
    status       TEXT NOT NULL,             -- running, success, failed
    n_ran INTEGER, n_up_to_date INTEGER, n_failed INTEGER, n_skipped INTEGER, n_not_due INTEGER
);
CREATE TABLE IF NOT EXISTS task_runs (
    run_id     INTEGER NOT NULL,
    task       TEXT NOT NULL,
    status     TEXT NOT NULL,
    reason     TEXT,
    attempts   INTEGER NOT NULL,
    started    REAL,
    ended      REAL,
    duration_s REAL,
    message    TEXT,
    error_tail TEXT,
    PRIMARY KEY (run_id, task)
);
CREATE TABLE IF NOT EXISTS attempts (
    run_id     INTEGER NOT NULL,
    task       TEXT NOT NULL,
    attempt    INTEGER NOT NULL,
    started    REAL NOT NULL,
    ended      REAL NOT NULL,
    duration_s REAL NOT NULL,
    status     TEXT NOT NULL,
    error_tail TEXT,
    PRIMARY KEY (run_id, task, attempt)
);
CREATE TABLE IF NOT EXISTS task_state (     -- what the up-to-date check compares against
    pipeline    TEXT NOT NULL,
    task        TEXT NOT NULL,
    def_hash    TEXT NOT NULL,
    last_status TEXT NOT NULL,
    inputs_sig  TEXT NOT NULL,               -- which files the inputs matched at that time
    last_run_id INTEGER NOT NULL,
    updated     REAL NOT NULL,
    PRIMARY KEY (pipeline, task)
);
"""


class History:
    """Thin wrapper around the SQLite history. Used from the main thread only."""

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)

    def close(self) -> None:
        self.conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def start_run(self, pipeline: str, mode: str, max_parallel: int, started: float) -> int:
        with self.conn:
            cur = self.conn.execute(
                "INSERT INTO runs (pipeline, mode, max_parallel, started, status) VALUES (?, ?, ?, ?, 'running')",
                (pipeline, mode, max_parallel, started))
        return cur.lastrowid

    def finish_run(self, run_id: int, ended: float, status: str, counts: dict) -> None:
        with self.conn:
            self.conn.execute(
                "UPDATE runs SET ended = ?, duration_s = ? - started, status = ?, n_ran = ?, n_up_to_date = ?,"
                " n_failed = ?, n_skipped = ?, n_not_due = ? WHERE run_id = ?",
                (ended, ended, status, counts["ran"], counts[UP_TO_DATE], counts[FAILED], counts[UPSTREAM_FAILED],
                 counts[CONDITION_FALSE], run_id))

    def record_task(self, run_id: int, name: str, outcome: "Outcome") -> None:
        duration = outcome.ended - outcome.started if outcome.started and outcome.ended else None
        with self.conn:
            self.conn.execute(
                "INSERT OR REPLACE INTO task_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (run_id, name, outcome.status, outcome.reason, len(outcome.attempts), outcome.started,
                 outcome.ended, duration, outcome.message, outcome.error_tail))
            self.conn.executemany(
                "INSERT OR REPLACE INTO attempts VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [(run_id, name, a.number, a.started, a.ended, a.ended - a.started,
                  SUCCESS if a.ok else FAILED, a.error_tail) for a in outcome.attempts])

    def set_state(self, pipeline: str, task: Task, status: str, run_id: int, inputs_sig: str) -> None:
        with self.conn:
            self.conn.execute("INSERT OR REPLACE INTO task_state VALUES (?, ?, ?, ?, ?, ?, ?)",
                              (pipeline, task.name, task.definition_hash(), status, inputs_sig, run_id, time.time()))

    def task_states(self, pipeline: str) -> dict[str, dict]:
        rows = self.conn.execute("SELECT * FROM task_state WHERE pipeline = ?", (pipeline,))
        return {r["task"]: dict(r) for r in rows}

    def last_run(self, pipeline: str) -> dict | None:
        row = self.conn.execute("SELECT * FROM runs WHERE pipeline = ? AND status != 'running' "
                                "ORDER BY run_id DESC LIMIT 1", (pipeline,)).fetchone()
        return dict(row) if row else None

    def run(self, run_id: int) -> dict | None:
        row = self.conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        return dict(row) if row else None

    def runs(self, pipeline: str, limit: int) -> list[dict]:
        rows = self.conn.execute("SELECT * FROM runs WHERE pipeline = ? ORDER BY run_id DESC LIMIT ?",
                                 (pipeline, limit))
        return [dict(r) for r in rows]

    def task_runs(self, run_id: int) -> dict[str, dict]:
        rows = self.conn.execute("SELECT * FROM task_runs WHERE run_id = ?", (run_id,))
        return {r["task"]: dict(r) for r in rows}

    def attempts(self, run_id: int) -> dict[str, list[dict]]:
        found: dict[str, list[dict]] = {}
        for r in self.conn.execute("SELECT * FROM attempts WHERE run_id = ? ORDER BY task, attempt", (run_id,)):
            found.setdefault(r["task"], []).append(dict(r))
        return found

    def latest_task_rows(self, pipeline: str) -> dict[str, dict]:
        rows = self.conn.execute(
            "SELECT t.* FROM task_runs t JOIN runs r USING (run_id) WHERE r.pipeline = ? "
            "AND t.run_id = (SELECT MAX(t2.run_id) FROM task_runs t2 JOIN runs r2 USING (run_id) "
            "                WHERE t2.task = t.task AND r2.pipeline = r.pipeline)", (pipeline,))
        return {r["task"]: dict(r) for r in rows}


# ====================================================================== execution
@dataclass
class Attempt:
    number: int
    started: float
    ended: float
    ok: bool
    error_tail: str = ""


@dataclass
class Outcome:
    status: str
    reason: str = ""
    started: float | None = None
    ended: float | None = None
    attempts: list[Attempt] = field(default_factory=list)
    message: str = ""
    error_tail: str = ""
    root: str | None = None                       # for skipped tasks: the failed task that caused it


@dataclass
class TaskContext:
    """Handed to a Python task that has a 'context' parameter."""
    task: str
    run_id: int
    attempt: int
    base_dir: Path
    inputs: dict[str, str]
    outputs: dict[str, str]

    def input(self, label: str) -> Path:
        return self.base_dir / self.inputs[label]

    def output(self, label: str) -> Path:
        return self.base_dir / self.outputs[label]

    def input_files(self, label: str | None = None) -> list[Path]:
        """Every file behind one input (or all inputs), with glob patterns expanded."""
        patterns = [self.inputs[label]] if label else list(self.inputs.values())
        return [p for pattern in patterns for p in expand(self.base_dir, pattern)]


class TaskTimeout(Exception):
    pass


class ShellError(Exception):
    def __init__(self, message: str, output: str):
        super().__init__(message)
        self.output = output


@contextmanager
def working_directory(path: Path):
    before = Path.cwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(before)


def _tail(text: str, lines: int = ERROR_TAIL_LINES) -> str:
    kept = [ln.rstrip() for ln in text.strip().splitlines() if ln.strip()][-lines:]
    return "\n".join(kept)[-2000:]


def _format_task_error(error: BaseException) -> str:
    """The traceback without the orchestrator's own frames, so the tail shows the task's code."""
    tb = error.__traceback__
    while tb is not None and tb.tb_frame.f_code.co_filename == __file__:
        tb = tb.tb_next
    return "".join(traceback.format_exception(type(error), error, tb))


def _call_with_timeout(func, kwargs: dict, timeout: float | None):
    if timeout is None:
        return func(**kwargs)
    box: dict = {}

    def target():
        try:
            box["value"] = func(**kwargs)
        except BaseException as error:  # noqa: BLE001 - handed back to the caller below
            box["error"] = error

    worker = threading.Thread(target=target, daemon=True)
    worker.start()
    worker.join(timeout)
    if worker.is_alive():
        raise TaskTimeout(f"timed out after {timeout:g}s (a Python task cannot be stopped from outside; "
                          "its thread is left to finish in the background)")
    if "error" in box:
        raise box["error"]
    return box.get("value")


def _kill_tree(proc: subprocess.Popen) -> None:
    if os.name == "nt":
        subprocess.run(["taskkill", "/F", "/T", "/PID", str(proc.pid)], capture_output=True)
    else:
        import signal
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def _run_shell(task: Task, ctx: TaskContext) -> str:
    command = task.shell.replace("{python}", f'"{sys.executable}"').replace("{run_id}", str(ctx.run_id))
    env = {**os.environ, "ORCH_TASK": task.name, "ORCH_RUN_ID": str(ctx.run_id), "ORCH_ATTEMPT": str(ctx.attempt)}
    proc = subprocess.Popen(command, shell=True, cwd=ctx.base_dir, env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
                            start_new_session=(os.name != "nt"))
    try:
        output, _ = proc.communicate(timeout=task.timeout)
    except subprocess.TimeoutExpired:
        _kill_tree(proc)
        output, _ = proc.communicate()
        raise ShellError(f"timed out after {task.timeout:g}s and was stopped", output or "") from None
    if proc.returncode != 0:
        raise ShellError(f"command exited with code {proc.returncode}", output or "")
    return _tail(output or "", 1)


def _run_python(task: Task, ctx: TaskContext) -> str:
    module_name, func_name = task.call.split(":")
    func = getattr(importlib.import_module(module_name), func_name)
    kwargs = dict(task.params)
    if "context" in inspect.signature(func).parameters:
        kwargs["context"] = ctx
    result = _call_with_timeout(func, kwargs, task.timeout)
    if isinstance(result, dict):
        return ", ".join(f"{k}={v}" for k, v in result.items())
    return "" if result is None else str(result)


def execute_task(task: Task, run_id: int, base_dir: Path, echo=print) -> Outcome:
    """Run one task with its retries. Never raises: a failure comes back as an Outcome."""
    attempts: list[Attempt] = []
    message, error_tail = "", ""
    for number in range(1, task.retries + 2):
        ctx = TaskContext(task.name, run_id, number, base_dir, task.inputs, task.outputs)
        started = time.time()
        try:
            message = _run_python(task, ctx) if task.call else _run_shell(task, ctx)
            attempts.append(Attempt(number, started, time.time(), True))
            return Outcome(SUCCESS, started=attempts[0].started, ended=attempts[-1].ended,
                           attempts=attempts, message=message)
        except ShellError as error:
            error_tail = _tail(f"{error.output}\n{error}")
        except Exception as error:  # noqa: BLE001 - any task error is recorded, never crashes the run
            error_tail = _tail(_format_task_error(error))
        attempts.append(Attempt(number, started, time.time(), False, error_tail))
        if number <= task.retries:
            wait = task.retry_delay * task.backoff ** (number - 1)
            last_line = error_tail.splitlines()[-1] if error_tail else "error"
            _say(echo, f"  retry   {task.name}: attempt {number} failed ({last_line}); next try in {wait:g}s")
            time.sleep(wait)
    return Outcome(FAILED, reason=f"failed after {len(attempts)} attempt(s)", started=attempts[0].started,
                   ended=attempts[-1].ended, attempts=attempts, error_tail=error_tail)


def _say(echo, text: str) -> None:
    if echo:
        with _print_lock:
            echo(text)


@dataclass
class RunResult:
    run_id: int | None
    status: str
    outcomes: dict[str, Outcome]
    report_path: Path | None = None
    plan: list[tuple[str, str, str]] | None = None    # dry run: (task, decision, reason)


def _select(pipeline: Pipeline, history: History, force, from_task, force_all, resume, echo):
    """Work out which tasks are forced and which are kept from the run being resumed."""
    named = list(force or []) + ([from_task] if from_task else [])
    unknown = [n for n in named if n not in pipeline.tasks]
    if unknown:
        raise PipelineError([f"unknown task '{n}'; tasks are: {', '.join(pipeline.order)}" for n in unknown])
    forced, kept, mode = set(force or []), {}, "run"
    if force:
        mode = "force: " + ", ".join(force)
    if from_task:
        forced |= pipeline.downstream({from_task})
        mode = f"from: {from_task}"
    if force_all:
        forced, mode = set(pipeline.tasks), "force all"
    if resume:
        last = history.last_run(pipeline.name)
        if last is None:
            _say(echo, "Nothing to resume (no earlier run recorded): running normally.")
        else:
            statuses = {t: r["status"] for t, r in history.task_runs(last["run_id"]).items()}
            redo = pipeline.downstream({t for t in pipeline.tasks if statuses.get(t) not in SATISFIED})
            kept = {t: last["run_id"] for t in pipeline.tasks if t not in redo}
            mode = f"resume of run {last['run_id']}"
    return forced, kept, mode


def _decide(task: Task, *, kept, forced, upstream_ran, state, base_dir) -> tuple[str, str]:
    """('run', reason) or (a final status, reason) for a task whose dependencies are settled."""
    if task.name in kept:
        return UP_TO_DATE, f"kept: finished OK in run {kept[task.name]}"
    ok, why = check_condition(task.run_if, base_dir)
    if not ok:
        return CONDITION_FALSE, why
    if task.name in forced:
        return "run", "forced"
    if upstream_ran:
        return "run", f"upstream {upstream_ran} re-ran"
    fresh, why = check_up_to_date(task, state, base_dir)
    return (UP_TO_DATE, why) if fresh else ("run", why)


def run_pipeline(pipeline: Pipeline, *, force=None, from_task=None, force_all=False, resume=False,
                 max_parallel=None, dry_run=False, write_report=True, echo=print) -> RunResult:
    """Run (or plan) the pipeline. Returns the outcome of every task."""
    limit = max_parallel or pipeline.max_parallel
    if str(pipeline.base_dir) not in sys.path:
        sys.path.insert(0, str(pipeline.base_dir))        # so 'call: module:function' finds the pipeline's modules
    with History(pipeline.history_db) as history:
        forced, kept, mode = _select(pipeline, history, force, from_task, force_all, resume, echo)
        states = history.task_states(pipeline.name)

        if dry_run:
            plan, will_run = [], set()
            for name in pipeline.order:
                task = pipeline.tasks[name]
                upstream = next((d for d in task.depends_on if d in will_run), None)
                decision, reason = _decide(task, kept=kept, forced=forced, upstream_ran=upstream,
                                           state=states.get(name), base_dir=pipeline.base_dir)
                if decision == "run":
                    will_run.add(name)
                    reason = reason.replace("re-ran", "will run")
                plan.append((name, decision, reason))
            return RunResult(None, "planned", {}, plan=plan)

        # Import the task modules once, up front, so import time (pandas can take seconds) is not
        # counted against the first task that happens to need it. A module that fails to import is
        # left for its task to report.
        for module in sorted({t.call.split(":")[0] for t in pipeline.tasks.values() if t.call}):
            try:
                importlib.import_module(module)
            except Exception:  # noqa: BLE001
                pass
        run_start = time.time()
        run_id = history.start_run(pipeline.name, mode, limit, run_start)
        outcomes: dict[str, Outcome] = {}
        ran: list[str] = []
        pending = list(pipeline.order)
        running: dict[cf.Future, str] = {}
        why_run: dict[str, str] = {}

        def settle(name: str, outcome: Outcome) -> None:
            outcomes[name] = outcome
            history.record_task(run_id, name, outcome)
            if outcome.status in (SUCCESS, FAILED):
                history.set_state(pipeline.name, pipeline.tasks[name], outcome.status, run_id,
                                  input_signature(pipeline.tasks[name], pipeline.base_dir))
            if outcome.status == SUCCESS:
                ran.append(name)
            if outcome.status in (SUCCESS, FAILED):
                took = outcome.ended - outcome.started
                tries = f", {len(outcome.attempts)} attempts" if len(outcome.attempts) > 1 else ""
                _say(echo, f"  {LABEL[outcome.status]:<7} {name} ({took:.2f}s{tries})")

        with working_directory(pipeline.base_dir), cf.ThreadPoolExecutor(max_workers=limit) as pool:
            while pending or running:
                progressed = False
                for name in list(pending):
                    task = pipeline.tasks[name]
                    if any(d not in outcomes for d in task.depends_on):
                        continue
                    failed = [d for d in task.depends_on if outcomes[d].status in (FAILED, UPSTREAM_FAILED)]
                    if failed:
                        roots = list(dict.fromkeys(outcomes[d].root or d for d in failed))
                        pending.remove(name)
                        settle(name, Outcome(UPSTREAM_FAILED, reason=f"skipped because {' and '.join(roots)} failed",
                                             root=roots[0]))
                        progressed = True
                        continue
                    upstream = next((d for d in task.depends_on if d in ran), None)
                    decision, reason = _decide(task, kept=kept, forced=forced, upstream_ran=upstream,
                                               state=states.get(name), base_dir=pipeline.base_dir)
                    if decision != "run":
                        pending.remove(name)
                        settle(name, Outcome(decision, reason=reason))
                        progressed = True
                        continue
                    if len(running) >= limit:
                        continue                  # ready, but every slot is busy: wait for one to free up
                    for path in task.outputs.values():
                        (pipeline.base_dir / path).parent.mkdir(parents=True, exist_ok=True)
                    pending.remove(name)
                    future = pool.submit(execute_task, task, run_id, pipeline.base_dir, echo)
                    running[future] = name
                    why_run[name] = reason
                    progressed = True
                if running:
                    done, _ = cf.wait(running, return_when=cf.FIRST_COMPLETED)
                    for future in done:
                        name = running.pop(future)
                        outcome = future.result()
                        outcome.reason = outcome.reason or why_run[name]
                        settle(name, outcome)
                elif pending and not progressed:
                    raise RuntimeError(f"scheduler stuck with pending tasks {pending}")

        counts = summarise(outcomes)
        status = FAILED if counts[FAILED] else SUCCESS
        history.finish_run(run_id, time.time(), status, counts)
        report_path = None
        if write_report:
            report_path = write_html_report(pipeline, history, run_id)
    return RunResult(run_id, status, outcomes, report_path=report_path)


def summarise(statuses) -> dict:
    values = [getattr(s, "status", s) for s in (statuses.values() if isinstance(statuses, dict) else statuses)]
    counts = {k: values.count(k) for k in (SUCCESS, FAILED, UPSTREAM_FAILED, UP_TO_DATE, CONDITION_FALSE)}
    counts["ran"] = counts[SUCCESS] + counts[FAILED]
    return counts


# ====================================================================== reports
def load_run_view(pipeline: Pipeline, history: History, run_id: int) -> dict:
    """Everything about one run, read back from the history, in pipeline order."""
    run = history.run(run_id)
    if run is None:
        raise PipelineError([f"run {run_id} is not in the history"])
    tasks, attempts = history.task_runs(run_id), history.attempts(run_id)
    names = [n for n in pipeline.order if n in tasks] + [n for n in tasks if n not in pipeline.tasks]
    rows = []
    for name in names:
        row = dict(tasks[name])
        row["attempt_rows"] = attempts.get(name, [])
        row["label"] = LABEL.get(row["status"], row["status"])
        rows.append(row)
    return {"run": run, "tasks": rows}


def _fmt_time(epoch: float | None, fmt="%Y-%m-%d %H:%M:%S") -> str:
    return datetime.fromtimestamp(epoch).strftime(fmt) if epoch else ""


def render_tree(pipeline: Pipeline, view: dict) -> str:
    run, by_name = view["run"], {t["task"]: t for t in view["tasks"]}
    width = max(len(n) for n in pipeline.order)
    lines = [f"Run {run['run_id']} of '{run['pipeline']}' ({run['mode']}, up to {run['max_parallel']} in parallel)"]
    for number, stage in enumerate(pipeline.stages(), start=1):
        lines.append(f"stage {number}")
        names = [n for n in stage if n in by_name]
        for i, name in enumerate(names):
            row = by_name[name]
            branch, stem = ("└── ", "    ") if i == len(names) - 1 else ("├── ", "│   ")
            if row["started"]:
                timing = f"at {row['started'] - run['started']:5.2f}s  took {row['duration_s']:5.2f}s"
            else:
                timing = " " * 23
            note = row["message"] or row["reason"] or ""
            if row["attempts"] > 1:
                note = f"{row['attempts']} attempts; " + note
            if row["status"] == FAILED:
                note = (row["error_tail"] or "").splitlines()[-1] if row["error_tail"] else row["reason"]
            if row["status"] in (UP_TO_DATE, CONDITION_FALSE, UPSTREAM_FAILED):
                note = row["reason"]
            lines.append(f"{branch}{name:<{width}}  {row['label']:<10}  {timing}  {note}".rstrip())
            if row["status"] == FAILED and row["attempts"] > 1:
                lines.append(f"{stem}{'':<{width}}  {'':<10}  {'':23}  ({row['attempts']} attempts)")
    counts = summarise([t["status"] for t in view["tasks"]])
    lines.append(
        f"Result: {run['status'].upper()} in {run['duration_s']:.1f}s | ran {counts['ran']} "
        f"({counts[FAILED]} failed), up to date {counts[UP_TO_DATE]}, skipped {counts[UPSTREAM_FAILED]}, "
        f"not due {counts[CONDITION_FALSE]}")
    return "\n".join(lines)


def render_plan(pipeline: Pipeline, plan: list[tuple[str, str, str]]) -> str:
    decided = {name: (decision, reason) for name, decision, reason in plan}
    width = max(len(n) for n in pipeline.order)
    lines = [f"Plan for '{pipeline.name}' (dry run: nothing is executed)"]
    for number, stage in enumerate(pipeline.stages(), start=1):
        lines.append(f"stage {number}")
        for i, name in enumerate(stage):
            decision, reason = decided[name]
            branch = "└── " if i == len(stage) - 1 else "├── "
            lines.append(f"{branch}{name:<{width}}  {LABEL[decision]:<10}  {reason}")
    to_run = sum(1 for _, d, _ in plan if d == "run")
    lines.append(f"{to_run} of {len(plan)} task(s) would run")
    return "\n".join(lines)


def write_html_report(pipeline: Pipeline, history: History, run_id: int, out: Path | None = None) -> Path:
    from jinja2 import Environment, FileSystemLoader, select_autoescape

    view = load_run_view(pipeline, history, run_id)
    run = view["run"]
    total = max(run["duration_s"] or 0.0, 0.001)
    for row in view["tasks"]:
        row["bars"] = [{
            "left": 100 * (a["started"] - run["started"]) / total,
            "width": max(100 * a["duration_s"] / total, 0.4),
            "status": a["status"], "title": f"attempt {a['attempt']}: {a['status']}, {a['duration_s']:.2f}s",
        } for a in row["attempt_rows"]]
    ticks = [{"left": 100 * i / 5, "label": f"{total * i / 5:.1f}s"} for i in range(6)]
    env = Environment(loader=FileSystemLoader(TEMPLATE_DIR), autoescape=select_autoescape(["html"]))
    html = env.get_template("run_report.html").render(
        run=run, tasks=view["tasks"], ticks=ticks, pipeline=pipeline, mermaid=to_mermaid(pipeline),
        started=_fmt_time(run["started"]), counts=summarise([t["status"] for t in view["tasks"]]))
    out = out or pipeline.report_dir / f"run_{run_id:04d}.html"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(html, encoding="utf-8")
    return out


def to_mermaid(pipeline: Pipeline, statuses: dict[str, str] | None = None) -> str:
    """The dependency graph as a mermaid flowchart (GitHub renders it inside a ```mermaid block)."""
    lines = ["flowchart LR"]
    for name in pipeline.order:
        task = pipeline.tasks[name]
        lines.append(f"    {name}([{name}])" if task.kind == "shell" else f"    {name}[{name}]")
    for name in pipeline.order:
        for dep in pipeline.tasks[name].depends_on:
            lines.append(f"    {dep} --> {name}")
    if statuses:
        styles = {SUCCESS: "fill:#1F4E78,color:#fff", UP_TO_DATE: "fill:#9DB7D5,color:#000",
                  FAILED: "fill:#E08A00,color:#000", UPSTREAM_FAILED: "fill:#d9d9d9,color:#595959",
                  CONDITION_FALSE: "fill:#ffffff,color:#595959"}
        for status, style in styles.items():
            members = [n for n in pipeline.order if statuses.get(n) == status]
            if members:
                lines.append(f"    classDef {status} {style}")
                lines.append(f"    class {','.join(members)} {status}")
    return "\n".join(lines)


def draw_gantt(pipeline: Pipeline, view: dict, out: Path) -> Path:
    """Matplotlib Gantt chart of one run: one row per task, one bar per attempt."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.patches import Patch

    navy, light, amber, grey = "#1F4E78", "#9DB7D5", "#E08A00", "#595959"
    run, rows = view["run"], view["tasks"]
    stage_of = {n: i for i, stage in enumerate(pipeline.stages(), start=1) for n in stage}
    total = run["duration_s"] or 0.0
    serial = sum(r["duration_s"] or 0.0 for r in rows)          # each task's time, retries and waits included
    ran = [r for r in rows if r["attempt_rows"]]
    slowest = max(ran, key=lambda r: r["duration_s"] or 0.0) if ran else None
    fig, ax = plt.subplots(figsize=(10, 0.42 * len(rows) + 2.2))
    for y, row in enumerate(rows):
        attempts = row["attempt_rows"]
        for a, b in zip(attempts, attempts[1:]):          # the wait between attempts (backoff)
            ax.plot([a["ended"] - run["started"], b["started"] - run["started"]], [y, y],
                    color=grey, linestyle=":", linewidth=1.2)
        for a in attempts:
            ax.barh(y, max(a["duration_s"], total * 0.004), left=a["started"] - run["started"], height=0.55,
                    color=navy if a["status"] == SUCCESS else amber, edgecolor="white", linewidth=0.5)
        if not attempts:
            ax.text(0, y, f"  {row['label'].lower()}", va="center", fontsize=8, color=grey)
        elif row["duration_s"] is not None:
            ax.text(row["ended"] - run["started"] + total * 0.01, y, f"{row['duration_s']:.2f}s",
                    va="center", fontsize=8, color=grey)
    ax.set_yticks(range(len(rows)))
    ax.set_yticklabels([f"{r['task']}  (stage {stage_of.get(r['task'], '?')})" for r in rows], fontsize=9)
    ax.invert_yaxis()
    ax.set_xlim(0, total * 1.12 if total else 1)
    ax.set_xlabel("seconds since the run started")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.grid(axis="x", color="#e6e6e6", linewidth=0.6)
    ax.set_axisbelow(True)
    ax.legend(handles=[Patch(color=navy, label="attempt succeeded"), Patch(color=amber, label="attempt failed"),
                       plt.Line2D([], [], color=grey, linestyle=":", label="waiting before retry")],
              loc="upper center", bbox_to_anchor=(0.5, -0.1 - 0.4 / len(rows)), ncol=3, fontsize=8, frameon=False)
    title = f"Tasks ran side by side: {total:.1f}s for the run instead of {serial:.1f}s one after another"
    if slowest is not None:
        tries = f", {len(slowest['attempt_rows'])} attempts" if len(slowest["attempt_rows"]) > 1 else ""
        title += f"\nThe slowest task, {slowest['task']} ({slowest['duration_s']:.1f}s{tries}), set the pace"
    ax.set_title(title, fontsize=11, loc="left", color="#222222")
    fig.tight_layout()
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=130)
    plt.close(fig)
    return out


# ====================================================================== command line
def _table(headers: list[str], rows: list[list]) -> str:
    cells = [headers] + [["" if v is None else str(v) for v in row] for row in rows]
    widths = [max(len(r[i]) for r in cells) for i in range(len(headers))]
    out = ["  ".join(v.ljust(w) for v, w in zip(row, widths)).rstrip() for row in cells]
    out.insert(1, "  ".join("-" * w for w in widths))
    return "\n".join(out)


def _secs(value) -> str:
    return "" if value is None else f"{value:.2f}s"


def cmd_run(pipeline: Pipeline, args) -> int:
    result = run_pipeline(pipeline, force=args.force, from_task=args.from_task, force_all=args.force_all,
                          resume=args.resume, max_parallel=args.max_parallel, dry_run=args.dry_run,
                          echo=None if args.quiet else print)
    if args.dry_run:
        print(render_plan(pipeline, result.plan))
        return 0
    with History(pipeline.history_db) as history:
        print(render_tree(pipeline, load_run_view(pipeline, history, result.run_id)))
    print(f"Report: {_rel(result.report_path, Path.cwd().resolve())}")
    failed = [n for n, o in result.outcomes.items() if o.status == FAILED]
    if failed:
        print(f"To continue after fixing the cause: python orchestrator.py run --resume")
        for name in failed:
            print(f"\n{name} error (last lines):\n" + "\n".join("    " + ln for ln in
                                                               result.outcomes[name].error_tail.splitlines()))
    return 1 if failed else 0


def cmd_validate(pipeline: Pipeline, args) -> int:
    stages = pipeline.stages()
    print(f"{args.pipeline} is valid: {len(pipeline.tasks)} tasks in {len(stages)} stages, "
          f"widest stage {max(len(s) for s in stages)} tasks, max {pipeline.max_parallel} in parallel")
    print("Order: " + " -> ".join(pipeline.order))
    return 0


def cmd_history(pipeline: Pipeline, args) -> int:
    with History(pipeline.history_db) as history:
        runs = history.runs(pipeline.name, args.limit)
    if not runs:
        print("No runs recorded yet.")
        return 0
    print(_table(["Run", "Started", "Mode", "Status", "Took", "Ran", "Up to date", "Failed", "Skipped"],
                 [[r["run_id"], _fmt_time(r["started"]), r["mode"], r["status"], _secs(r["duration_s"]),
                   r["n_ran"], r["n_up_to_date"], r["n_failed"], r["n_skipped"]] for r in runs]))
    return 0


def cmd_status(pipeline: Pipeline, args) -> int:
    with History(pipeline.history_db) as history:
        latest = history.latest_task_rows(pipeline.name)
    rows = []
    for name in pipeline.order:
        row = latest.get(name)
        if row is None:
            rows.append([name, "never run", "", "", "", ""])
            continue
        note = row["reason"] if row["status"] != FAILED else (row["error_tail"] or "").splitlines()[-1:]
        note = note[0] if isinstance(note, list) and note else note
        rows.append([name, row["status"], row["run_id"], _fmt_time(row["ended"]), _secs(row["duration_s"]),
                     note or row["message"]])
    print(_table(["Task", "Last status", "Run", "Finished", "Took", "Why (or error)"], rows))
    return 0


def cmd_graph(pipeline: Pipeline, args) -> int:
    statuses = None
    if args.status:
        with History(pipeline.history_db) as history:
            statuses = {t: r["status"] for t, r in history.latest_task_rows(pipeline.name).items()}
    text = to_mermaid(pipeline, statuses)
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(text + "\n", encoding="utf-8")
        print(f"Mermaid diagram written to {args.out}")
    else:
        print(text)
    return 0


def _pick_run(history: History, pipeline: Pipeline, run_id: int | None) -> int:
    if run_id:
        return run_id
    last = history.last_run(pipeline.name)
    if last is None:
        raise PipelineError(["no runs recorded yet"])
    return last["run_id"]


def cmd_chart(pipeline: Pipeline, args) -> int:
    with History(pipeline.history_db) as history:
        run_id = _pick_run(history, pipeline, args.run)
        out = draw_gantt(pipeline, load_run_view(pipeline, history, run_id), Path(args.out))
    print(f"Gantt chart of run {run_id} written to {out}")
    return 0


def cmd_report(pipeline: Pipeline, args) -> int:
    with History(pipeline.history_db) as history:
        run_id = _pick_run(history, pipeline, args.run)
        out = write_html_report(pipeline, history, run_id)
    print(f"HTML report of run {run_id} written to {out}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Dependency-aware task runner for small data pipelines.")
    sub = parser.add_subparsers(dest="command")

    def add(name, help_text):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("-p", "--pipeline", default=DEFAULT_PIPELINE, help="pipeline YAML file (default: pipeline.yaml)")
        return p

    run = add("run", "run the pipeline (only what is out of date)")
    run.add_argument("--dry-run", action="store_true", help="print the plan and run nothing")
    run.add_argument("--force", nargs="+", metavar="TASK", help="re-run these tasks even if up to date")
    run.add_argument("--from", dest="from_task", metavar="TASK", help="re-run this task and everything downstream")
    run.add_argument("--force-all", action="store_true", help="re-run every task")
    run.add_argument("--resume", action="store_true", help="re-run only what failed (or was skipped) last time")
    run.add_argument("--max-parallel", type=int, help="override max_parallel from the YAML")
    run.add_argument("-q", "--quiet", action="store_true", help="no live progress lines, only the final tree")
    add("validate", "check the pipeline definition")
    hist = add("history", "list recent runs")
    hist.add_argument("-n", "--limit", type=int, default=10, help="how many runs (default 10)")
    add("status", "last state of each task")
    graph = add("graph", "print the graph as a mermaid diagram")
    graph.add_argument("--out", help="write to this file instead of the screen")
    graph.add_argument("--status", action="store_true", help="colour tasks by their last status")
    chart = add("chart", "draw a Gantt chart (PNG) of a run")
    chart.add_argument("--run", type=int, help="run number (default: the latest)")
    chart.add_argument("--out", default="output/run_gantt.png", help="PNG file (default output/run_gantt.png)")
    report = add("report", "rebuild the HTML report of a run")
    report.add_argument("--run", type=int, help="run number (default: the latest)")
    return parser


COMMANDS = {"run": cmd_run, "validate": cmd_validate, "history": cmd_history, "status": cmd_status,
            "graph": cmd_graph, "chart": cmd_chart, "report": cmd_report}


def main(argv=None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0].startswith("-") and argv[0] not in ("-h", "--help"):
        argv = ["run"] + argv
    args = build_parser().parse_args(argv)
    try:
        pipeline = load_pipeline(args.pipeline)
        return COMMANDS[args.command](pipeline, args)
    except PipelineError as error:
        print(f"Pipeline problem(s) in {args.pipeline}:")
        for problem in error.problems:
            print(f"  - {problem}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
