"""Tests for orchestrator.py. Run with: python -m pytest"""
import os
import shutil
import sqlite3
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import orchestrator as orc  # noqa: E402


def make(tmp_path, tasks, **top):
    return orc.parse_pipeline({"pipeline": "test", "max_parallel": 4, "tasks": tasks, **top}, tmp_path)


def run(pipeline, **options):
    return orc.run_pipeline(pipeline, echo=None, write_report=False, **options)


def statuses(result):
    return {name: outcome.status for name, outcome in result.outcomes.items()}


def test_validation_reports_the_cycle_path_and_every_other_problem(tmp_path):
    tasks = [
        {"name": "a", "call": "m:f", "depends_on": ["c"]},
        {"name": "b", "call": "m:f", "depends_on": ["a"]},
        {"name": "c", "call": "m:f", "depends_on": ["b"]},
        {"name": "d", "shell": "echo hi", "depends_on": ["extrct"], "retires": 2},
        {"name": "d", "shell": "echo again"},
        {"name": "extract", "call": "not a reference"},
    ]
    with pytest.raises(orc.PipelineError) as error:
        make(tmp_path, tasks)
    problems = "\n".join(error.value.problems)
    assert "dependency cycle: a -> b -> c -> a" in problems
    assert "unknown field 'retires' (did you mean 'retries'?)" in problems
    assert "depends on 'extrct', which is not defined (did you mean 'extract'?)" in problems
    assert "duplicate task name 'd'" in problems
    assert "'call' must look like module:function" in problems


def test_topological_order_and_stages(tmp_path):
    # declared out of order on purpose
    pipeline = make(tmp_path, [
        {"name": "report", "call": "m:f", "depends_on": ["load"]},
        {"name": "load", "call": "m:f", "depends_on": ["clean_a", "clean_b"]},
        {"name": "clean_a", "call": "m:f", "depends_on": ["extract"]},
        {"name": "clean_b", "call": "m:f", "depends_on": ["extract"]},
        {"name": "extract", "call": "m:f"},
    ])
    assert pipeline.order == ["extract", "clean_a", "clean_b", "load", "report"]
    assert pipeline.stages() == [["extract"], ["clean_a", "clean_b"], ["load"], ["report"]]
    assert pipeline.downstream({"clean_b"}) == {"clean_b", "load", "report"}


def test_independent_tasks_really_run_at_the_same_time(tmp_path):
    tasks = [{"name": f"t{i}", "call": "steps_for_tests:sleep_task", "params": {"seconds": 0.6}} for i in range(3)]
    started = time.perf_counter()
    result = run(make(tmp_path, tasks), max_parallel=3)
    wall = time.perf_counter() - started
    spans = [(o.started, o.ended) for o in result.outcomes.values()]
    assert wall < 1.5                                          # one after another would take 1.8s or more
    assert max(s for s, _ in spans) < min(e for _, e in spans)  # all three were running at one moment

    result = run(make(tmp_path / "serial", tasks), max_parallel=1)
    spans = sorted((o.started, o.ended) for o in result.outcomes.values())
    assert all(spans[i][1] <= spans[i + 1][0] + 0.01 for i in range(2))   # limit 1: no overlap


def test_a_failure_skips_downstream_while_a_parallel_branch_completes(tmp_path):
    pipeline = make(tmp_path, [
        {"name": "a", "call": "steps_for_tests:fail_task", "params": {"message": "source file is corrupt"}},
        {"name": "b", "call": "steps_for_tests:sleep_task", "params": {"seconds": 0}, "depends_on": ["a"]},
        {"name": "c", "call": "steps_for_tests:sleep_task", "params": {"seconds": 0}, "depends_on": ["b"]},
        {"name": "x", "call": "steps_for_tests:sleep_task", "params": {"seconds": 0.3}},
        {"name": "y", "call": "steps_for_tests:sleep_task", "params": {"seconds": 0}, "depends_on": ["x"]},
    ])
    result = run(pipeline)
    assert statuses(result) == {"a": "failed", "b": "upstream_failed", "c": "upstream_failed",
                                "x": "success", "y": "success"}
    assert result.outcomes["c"].reason == "skipped because a failed"
    assert "RuntimeError: source file is corrupt" in result.outcomes["a"].error_tail
    assert result.status == "failed"


def test_retries_with_backoff_are_recorded_attempt_by_attempt(tmp_path):
    pipeline = make(tmp_path, [{"name": "fetch", "call": "steps_for_tests:flaky", "params": {"fail_times": 2},
                                "retries": 2, "retry_delay": 0.1, "backoff": 2}])
    result = run(pipeline)
    attempts = result.outcomes["fetch"].attempts
    assert result.outcomes["fetch"].status == "success" and len(attempts) == 3
    assert attempts[1].started - attempts[0].ended >= 0.1 - 0.01     # first wait: retry_delay
    assert attempts[2].started - attempts[1].ended >= 0.2 - 0.01     # second wait: doubled
    with sqlite3.connect(pipeline.history_db) as conn:
        rows = conn.execute("SELECT attempt, status FROM attempts WHERE run_id = ? ORDER BY attempt",
                            (result.run_id,)).fetchall()
    conn.close()
    assert rows == [(1, "failed"), (2, "failed"), (3, "success")]

    pipeline = make(tmp_path / "fewer", [{"name": "fetch", "call": "steps_for_tests:flaky",
                                          "params": {"fail_times": 2}, "retries": 1, "retry_delay": 0}])
    outcome = run(pipeline).outcomes["fetch"]
    assert outcome.status == "failed" and len(outcome.attempts) == 2
    assert "ConnectionError: attempt 2 could not connect" in outcome.error_tail


def test_up_to_date_detection_and_what_invalidates_it(tmp_path):
    (tmp_path / "src.txt").write_text("hello")
    for n in (1, 2):
        (tmp_path / f"extra_{n}.txt").write_text(str(n))
    tasks = [
        {"name": "first", "call": "steps_for_tests:copy_upper",
         "inputs": {"src": "src.txt", "extra": "extra_*.txt"}, "outputs": {"dst": "out/mid.txt"}},
        {"name": "second", "call": "steps_for_tests:copy_upper", "depends_on": ["first"],
         "inputs": {"src": "out/mid.txt"}, "outputs": {"dst": "out/final.txt"}},
    ]
    pipeline = make(tmp_path, tasks)
    assert statuses(run(pipeline)) == {"first": "success", "second": "success"}
    assert (tmp_path / "out/final.txt").read_text() == "HELLO"
    assert statuses(run(pipeline)) == {"first": "up_to_date", "second": "up_to_date"}

    # an input newer than the output: rebuild it, and the task downstream follows
    old = time.time() - 100
    os.utime(tmp_path / "out/mid.txt", (old, old))
    result = run(pipeline)
    assert statuses(result) == {"first": "success", "second": "success"}
    assert result.outcomes["first"].reason == "input changed: src.txt"
    assert result.outcomes["second"].reason == "upstream first re-ran"

    # a change to the task definition (here its params) invalidates only that task
    tasks[1]["params"] = {"suffix": "!"}
    result = run(make(tmp_path, tasks))
    assert statuses(result) == {"first": "up_to_date", "second": "success"}
    assert result.outcomes["second"].reason == "task definition changed"
    assert (tmp_path / "out/final.txt").read_text() == "HELLO!"

    # a deleted output, and --force / --from
    (tmp_path / "out/final.txt").unlink()
    assert run(make(tmp_path, tasks)).outcomes["second"].reason == "output missing: out/final.txt"
    assert statuses(run(make(tmp_path, tasks), force=["first"])) == {"first": "success", "second": "success"}
    assert statuses(run(make(tmp_path, tasks), from_task="second")) == {"first": "up_to_date", "second": "success"}

    # a file disappearing from a wildcard input is a change too, although nothing left is newer
    (tmp_path / "extra_2.txt").unlink()
    assert run(make(tmp_path, tasks)).outcomes["first"].reason == "input file removed: extra_2.txt"


def test_resume_reruns_only_what_failed_and_what_depends_on_it(tmp_path):
    (tmp_path / "STOP").write_text("")
    pipeline = make(tmp_path, [
        {"name": "a", "call": "steps_for_tests:sleep_task", "params": {"seconds": 0}},
        {"name": "b", "call": "steps_for_tests:fail_if_exists", "params": {"flag": "STOP"},
         "depends_on": ["a"], "outputs": {"out": "b.txt"}},
        {"name": "c", "call": "steps_for_tests:sleep_task", "params": {"seconds": 0}, "depends_on": ["b"]},
        {"name": "x", "call": "steps_for_tests:sleep_task", "params": {"seconds": 0}},
    ])
    first = run(pipeline)
    assert statuses(first) == {"a": "success", "b": "failed", "c": "upstream_failed", "x": "success"}

    (tmp_path / "STOP").unlink()                    # the cause is fixed
    resumed = run(pipeline, resume=True)
    # a and x have no outputs, so a normal run would repeat them; resume keeps them
    assert statuses(resumed) == {"a": "up_to_date", "b": "success", "c": "success", "x": "up_to_date"}
    assert resumed.outcomes["a"].reason == f"kept: finished OK in run {first.run_id}"
    with orc.History(pipeline.history_db) as history:
        assert history.run(resumed.run_id)["mode"] == f"resume of run {first.run_id}"


def test_shell_timeout_and_run_conditions(tmp_path, monkeypatch):
    monkeypatch.delenv("PIPELINE_SEND_EMAIL", raising=False)
    pipeline = make(tmp_path, [
        {"name": "slow", "shell": '{python} -c "import time; time.sleep(20)"', "timeout": 1},
        {"name": "hello", "shell": '{python} -c "print(\'hello from the shell\')"'},
        {"name": "email", "call": "steps_for_tests:sleep_task", "params": {"seconds": 0},
         "run_if": {"env": "PIPELINE_SEND_EMAIL=1"}},
        {"name": "after_email", "call": "steps_for_tests:sleep_task", "params": {"seconds": 0},
         "depends_on": ["email"]},
    ])
    started = time.perf_counter()
    result = run(pipeline)
    assert time.perf_counter() - started < 15
    assert result.outcomes["slow"].status == "failed"
    assert "timed out after 1s" in result.outcomes["slow"].error_tail
    assert result.outcomes["hello"].message == "hello from the shell"
    assert result.outcomes["email"].status == "condition_false"
    assert result.outcomes["after_email"].status == "success"     # a task that is not due does not block others

    monkeypatch.setenv("PIPELINE_SEND_EMAIL", "1")
    assert run(pipeline).outcomes["email"].status == "success"


def test_end_to_end_on_the_sample_data(tmp_path):
    shutil.copy2(ROOT / "pipeline.yaml", tmp_path)
    shutil.copy2(ROOT / "example_steps.py", tmp_path)
    (tmp_path / "data/raw").mkdir(parents=True)
    for name in ["customers.csv", "products.csv", "sales_targets.csv",
                 "orders_2026_07.csv", "orders_2026_08.csv", "orders_2026_09.csv"]:
        shutil.copy2(ROOT / "data/raw" / name, tmp_path / "data/raw")
    pipeline = orc.load_pipeline(tmp_path / "pipeline.yaml")

    result = orc.run_pipeline(pipeline, echo=None)
    done = statuses(result)
    assert all(s == "success" for name, s in done.items() if name != "email_report")
    assert done["email_report"] in ("success", "condition_false")      # weekdays only
    assert len(result.outcomes["fetch_targets"].attempts) == 3          # seeded: fails twice, then works

    out = tmp_path / "output"
    valid = sum(1 for _ in open(out / "staging/orders_valid.csv")) - 1
    rejected = sum(1 for _ in open(out / "staging/orders_rejected.csv")) - 1
    raw = sum(sum(1 for _ in open(tmp_path / f"data/raw/orders_2026_0{m}.csv")) - 1 for m in (7, 8, 9))
    assert valid + rejected == raw and rejected > 0                     # nothing dropped silently
    with sqlite3.connect(out / "warehouse.db") as conn:
        assert conn.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0] == valid
    conn.close()
    assert (out / "reports/sales_summary.xlsx").exists() and result.report_path.exists()
    assert "Timeline" in result.report_path.read_text(encoding="utf-8")

    again = statuses(orc.run_pipeline(pipeline, echo=None, write_report=False))
    assert set(again.values()) <= {"up_to_date", "condition_false"}
