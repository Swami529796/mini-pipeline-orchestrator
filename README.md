# Mini Pipeline Orchestrator (Python)

A small task runner for a reporting team's morning chain of scripts. You describe the steps in a YAML file (what each step runs, what it needs, what files it reads and writes), and it runs them in the right order, side by side where it can, retries the flaky ones, skips what is already up to date, and after a failure picks up exactly where it stopped. Every run is logged in SQLite and comes with a timeline report. Pure Python: the standard library plus pyyaml and jinja2; no Airflow, no server.

![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)
![YAML](https://img.shields.io/badge/YAML-pipelines-CB171E?style=flat&logo=yaml&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-003B57?style=flat&logo=sqlite&logoColor=white)
![Jinja](https://img.shields.io/badge/Jinja-HTML%20report-B41717?style=flat&logo=jinja&logoColor=white)
![pandas](https://img.shields.io/badge/pandas-150458?style=flat&logo=pandas&logoColor=white)
![Tests](https://img.shields.io/badge/tests-9%20passing-brightgreen?style=flat)
![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=flat)

---

## The Problem

Every morning the reporting team runs the same chain: pull the order extracts, clean them, load them into a database, build the Excel summary, e-mail it to finance. It lives in a batch file, or in someone's head. When one step fails halfway:

- nobody notices which step failed, because the batch file carries on
- the later steps run anyway, on yesterday's data, and the wrong numbers go out
- the fix is to run the whole chain again from the top, including the slow steps that were fine
- one flaky step (a shared drive that does not answer the first time) means someone re-runs it by hand

Tools such as Airflow solve this, but they need a server, a database and someone to look after them. That is too much for a small team on one Windows PC.

## The Solution

```bash
python orchestrator.py
```

1. **Read and check** `pipeline.yaml`: unknown fields, duplicate names, dependencies that do not exist, and dependency cycles (with the cycle spelled out) are all reported before anything runs
2. **Work out the order** from the dependencies (a *topological order*: every task comes after the tasks it needs)
3. **Decide what needs to run.** Like the classic `make` tool, a task is skipped as *up to date* when its output files exist, are newer than its input files, and its own definition has not changed since it last succeeded
4. **Run** the tasks whose dependencies are done, up to `max_parallel` at a time, retrying failures with a growing pause (*backoff*). A failed task skips everything downstream of it; independent branches carry on
5. **Record** every run, task and attempt in `output/history.db`, print a tree of the run with timings, and write an HTML report with a timeline

The example pipeline in this repository does real work on bundled sample files: it combines three monthly order extracts, validates them (rejected rows are kept, each with a reason), joins and enriches them with pandas, loads a SQLite warehouse, builds an Excel summary against targets and a top-customer list, and writes the e-mail with the workbook attached. Its dependency graph, as exported by `python orchestrator.py graph`:

```mermaid
flowchart LR
    extract_orders[extract_orders]
    extract_customers[extract_customers]
    extract_products[extract_products]
    fetch_targets[fetch_targets]
    archive_raw([archive_raw])
    validate_orders[validate_orders]
    transform[transform]
    load_warehouse[load_warehouse]
    build_summary_excel[build_summary_excel]
    build_top_customers[build_top_customers]
    email_report[email_report]
    extract_orders --> validate_orders
    extract_customers --> validate_orders
    extract_products --> validate_orders
    validate_orders --> transform
    transform --> load_warehouse
    load_warehouse --> build_summary_excel
    fetch_targets --> build_summary_excel
    load_warehouse --> build_top_customers
    build_summary_excel --> email_report
    build_top_customers --> email_report
```

Rectangles are Python functions; the rounded box is a shell command. A task is defined like this:

```yaml
  - name: fetch_targets
    call: example_steps:fetch_targets          # or  shell: "some command"
    params: {seed: 21, failure_rate: 0.5, latency_s: 0.4}
    inputs: {targets: data/raw/sales_targets.csv}
    outputs: {targets: output/staging/targets.csv}
    retries: 3
    retry_delay: 0.5                           # seconds; then 1s, 2s (backoff: 2)
    backoff: 2
```

## Sample Run

The four runs below were made one after another on the sample data, from a clean `output/` folder.

### Run 1: first run, everything runs

```
  retry   fetch_targets: attempt 1 failed (ConnectionError: \\fileserver\finance\targets did not respond (simulated outage)); next try in 0.5s
  retry   fetch_targets: attempt 2 failed (ConnectionError: \\fileserver\finance\targets did not respond (simulated outage)); next try in 1s
Run 1 of 'daily-sales' (run, up to 4 in parallel)
stage 1
├── extract_orders       OK          at  0.03s  took  0.18s  7,796 rows from 3 files
├── extract_customers    OK          at  0.03s  took  0.08s  320 rows
├── extract_products     OK          at  0.03s  took  0.07s  60 rows
├── fetch_targets        OK          at  0.05s  took  2.72s  3 attempts; 16 region-month targets
└── archive_raw          OK          at  0.13s  took  0.52s  never run before
stage 2
└── validate_orders      OK          at  0.23s  took  0.15s  7,613 valid, 183 rejected with a reason
stage 3
└── transform            OK          at  0.40s  took  0.25s  7,613 rows, Rs 128,495,622 of sales
stage 4
└── load_warehouse       OK          at  0.66s  took  0.16s  7,613 fact rows and 2 dimensions
stage 5
├── build_summary_excel  OK          at  2.78s  took  1.53s  3 sheets; 9 of 12 region-months below target
└── build_top_customers  OK          at  0.84s  took  0.02s  top 20 customers
stage 6
└── email_report         OK          at  4.34s  took  0.11s  saved for finance-team@example.com (not sent)
Result: SUCCESS in 4.5s | ran 11 (0 failed), up to date 0, skipped 0, not due 0
Report: output/runs/run_0001.html
```

(The live "OK ..." progress lines printed while tasks finish are left out here, apart from the retries.)

![Gantt chart of run 1](images/run_gantt.png)

**What this says:** the four quick extract tasks and the archive ran at the same time as the flaky `fetch_targets`, and the whole order chain (validate, transform, load) finished while `fetch_targets` was still waiting to retry. `archive_raw` started at 0.13s rather than 0.03s because only four tasks may run at once. The saving here is modest (4.5s instead of 5.8s one after another) because most of this pipeline is a straight chain; the more independent branches a pipeline has, the more running them side by side saves. `build_summary_excel` waits for both the warehouse and the targets, so the slow, retried download sets the finishing time. Its own 1.53s is mostly loading the Excel library (about 1.2s on this PC).

### Run 2: nothing changed, nothing runs

```
Run 2 of 'daily-sales' (run, up to 4 in parallel)
stage 1
├── extract_orders       UP TO DATE                           outputs newer than inputs
├── extract_customers    UP TO DATE                           outputs newer than inputs
...
stage 6
└── email_report         UP TO DATE                           outputs newer than inputs
Result: SUCCESS in 0.1s | ran 0 (0 failed), up to date 11, skipped 0, not due 0
```

### Run 3: a late file arrives with a renamed column

`python make_sample_data.py --late-file broken` drops in an October extract where the billing system has renamed `qty` to `quantity`. First, the plan:

```
Plan for 'daily-sales' (dry run: nothing is executed)
stage 1
├── extract_orders       WILL RUN    new input file: data/raw/orders_2026_10.csv
├── extract_customers    UP TO DATE  outputs newer than inputs
├── extract_products     UP TO DATE  outputs newer than inputs
├── fetch_targets        UP TO DATE  outputs newer than inputs
└── archive_raw          WILL RUN    new input file: data/raw/orders_2026_10.csv
stage 2
└── validate_orders      WILL RUN    upstream extract_orders will run
...
8 of 11 task(s) would run
```

Then the run:

```
Run 3 of 'daily-sales' (run, up to 4 in parallel)
stage 1
├── extract_orders       FAILED      at  0.03s  took  0.09s  ValueError: orders_2026_10.csv is missing required column(s): qty (found: order_id, order_date, customer_id, product_code, quantity, unit_price_rs)
├── extract_customers    UP TO DATE                           outputs newer than inputs
├── extract_products     UP TO DATE                           outputs newer than inputs
├── fetch_targets        UP TO DATE                           outputs newer than inputs
└── archive_raw          OK          at  0.07s  took  0.54s  new input file: data/raw/orders_2026_10.csv
stage 2
└── validate_orders      SKIPPED                              skipped because extract_orders failed
stage 3
└── transform            SKIPPED                              skipped because extract_orders failed
stage 4
└── load_warehouse       SKIPPED                              skipped because extract_orders failed
stage 5
├── build_summary_excel  SKIPPED                              skipped because extract_orders failed
└── build_top_customers  SKIPPED                              skipped because extract_orders failed
stage 6
└── email_report         SKIPPED                              skipped because extract_orders failed
Result: FAILED in 0.6s | ran 2 (1 failed), up to date 3, skipped 6, not due 0
Report: output/runs/run_0003.html
To continue after fixing the cause: python orchestrator.py run --resume

extract_orders error (last lines):
    Traceback (most recent call last):
      File "D:\Swami's Github\mini-pipeline-orchestrator\example_steps.py", line 46, in extract_orders
        _require(frame, required_columns, path.name)
      File "D:\Swami's Github\mini-pipeline-orchestrator\example_steps.py", line 35, in _require
        raise ValueError(f"{source} is missing required column(s): {', '.join(missing)} "
    ValueError: orders_2026_10.csv is missing required column(s): qty (found: order_id, order_date, customer_id, product_code, quantity, unit_price_rs)
```

**What this says:** the failure is named, the cause is on screen, the exit code is 1 (so a scheduler or batch file can see it), and no report was built on stale data. The archive, which does not depend on the failed step, still ran. `python orchestrator.py graph --status` shows the same run as a coloured diagram:

```mermaid
flowchart LR
    extract_orders[extract_orders]
    extract_customers[extract_customers]
    extract_products[extract_products]
    fetch_targets[fetch_targets]
    archive_raw([archive_raw])
    validate_orders[validate_orders]
    transform[transform]
    load_warehouse[load_warehouse]
    build_summary_excel[build_summary_excel]
    build_top_customers[build_top_customers]
    email_report[email_report]
    extract_orders --> validate_orders
    extract_customers --> validate_orders
    extract_products --> validate_orders
    validate_orders --> transform
    transform --> load_warehouse
    load_warehouse --> build_summary_excel
    fetch_targets --> build_summary_excel
    load_warehouse --> build_top_customers
    build_summary_excel --> email_report
    build_top_customers --> email_report
    classDef success fill:#1F4E78,color:#fff
    class archive_raw success
    classDef up_to_date fill:#9DB7D5,color:#000
    class extract_customers,extract_products,fetch_targets up_to_date
    classDef failed fill:#E08A00,color:#000
    class extract_orders failed
    classDef upstream_failed fill:#d9d9d9,color:#595959
    class validate_orders,transform,load_warehouse,build_summary_excel,build_top_customers,email_report upstream_failed
```

### Run 4: fix the file and resume

After `python make_sample_data.py --late-file good` (the corrected file), `python orchestrator.py run --resume`:

```
Run 4 of 'daily-sales' (resume of run 3, up to 4 in parallel)
stage 1
├── extract_orders       OK          at  0.03s  took  0.14s  10,119 rows from 4 files
├── extract_customers    UP TO DATE                           kept: finished OK in run 3
├── extract_products     UP TO DATE                           kept: finished OK in run 3
├── fetch_targets        UP TO DATE                           kept: finished OK in run 3
└── archive_raw          UP TO DATE                           kept: finished OK in run 3
stage 2
└── validate_orders      OK          at  0.18s  took  0.14s  9,882 valid, 237 rejected with a reason
stage 3
└── transform            OK          at  0.34s  took  0.27s  9,882 rows, Rs 168,231,104 of sales
stage 4
└── load_warehouse       OK          at  0.62s  took  0.20s  9,882 fact rows and 2 dimensions
stage 5
├── build_summary_excel  OK          at  0.84s  took  1.42s  3 sheets; 12 of 16 region-months below target
└── build_top_customers  OK          at  0.84s  took  0.02s  top 20 customers
stage 6
└── email_report         OK          at  2.27s  took  0.11s  saved for finance-team@example.com (not sent)
Result: SUCCESS in 2.4s | ran 7 (0 failed), up to date 4, skipped 0, not due 0
Report: output/runs/run_0004.html
```

Only the failed task and the six that depend on it ran. The flaky download was not repeated.

### History and status

`python orchestrator.py history`:

```
Run  Started              Mode             Status   Took   Ran  Up to date  Failed  Skipped
---  -------------------  ---------------  -------  -----  ---  ----------  ------  -------
4    2026-12-14 14:24:05  resume of run 3  success  2.40s  7    4           0       0
3    2026-12-14 14:23:59  run              failed   0.63s  2    3           1       6
2    2026-12-14 14:23:53  run              success  0.10s  0    11          0       0
1    2026-12-14 14:23:45  run              success  4.47s  11   0           0       0
```

`python orchestrator.py status` (the last state of each task, and why it last ran):

```
Task                 Last status  Run  Finished             Took   Why (or error)
-------------------  -----------  ---  -------------------  -----  -----------------------------------
extract_orders       success      4    2026-12-14 14:24:05  0.14s  last run failed
extract_customers    up_to_date   4                                kept: finished OK in run 3
extract_products     up_to_date   4                                kept: finished OK in run 3
fetch_targets        up_to_date   4                                kept: finished OK in run 3
archive_raw          up_to_date   4                                kept: finished OK in run 3
validate_orders      success      4    2026-12-14 14:24:05  0.14s  upstream extract_orders re-ran
transform            success      4    2026-12-14 14:24:06  0.27s  upstream validate_orders re-ran
load_warehouse       success      4    2026-12-14 14:24:06  0.20s  upstream transform re-ran
build_summary_excel  success      4    2026-12-14 14:24:07  1.42s  upstream load_warehouse re-ran
build_top_customers  success      4    2026-12-14 14:24:06  0.02s  upstream load_warehouse re-ran
email_report         success      4    2026-12-14 14:24:07  0.11s  upstream build_summary_excel re-ran
```

Each run also writes `output/runs/run_NNNN.html`: summary tiles, a timeline with one bar per attempt (failed attempts in amber), and a task table with the last lines of any error.

## What It Handles

| Situation | What the orchestrator does |
|---|---|
| A typo in the YAML (`retires: 2`) | Stops before running: `unknown field 'retires' (did you mean 'retries'?)` |
| A dependency on a task that does not exist | Reported with the closest real name |
| A dependency cycle | Reported as a path: `dependency cycle: a -> b -> c -> a` |
| Two tasks with the same name, or writing the same output file | Reported |
| Independent tasks | Run side by side (threads), never more than `max_parallel` at once |
| A flaky step | Retried `retries` times, waiting `retry_delay`, then x `backoff` each time; every attempt is logged |
| A step that hangs | `timeout`: a shell command is stopped (with its child processes); a Python task is marked failed |
| A failed step | Everything downstream is marked "skipped because X failed"; other branches carry on; exit code 1 |
| Nothing changed since the last run | Tasks are skipped as up to date |
| An input file changed, a file was added to or removed from a wildcard input, an output was deleted, or the task's definition was edited | That task re-runs, and so does everything downstream of it |
| A step that should only run on some days or when a file is present | `run_if` with `weekdays`, `file_exists` or `env`; a task that is not due does not block the tasks after it |
| You want to re-run part of the graph | `--force TASK`, `--from TASK` (the task and all its descendants) or `--force-all` |
| A run failed and the cause is fixed | `--resume`: only the failed and skipped tasks run; everything that finished stays as it is |
| Bad rows in the example data | Kept in `orders_rejected.csv` with a reason (duplicate id, bad date, zero quantity, unknown product or customer), never dropped silently |

## How to Use

```bash
pip install -r requirements.txt
```

Create the sample input files (fixed seed):

```bash
python make_sample_data.py
```

Run the pipeline (only what is out of date):

```bash
python orchestrator.py
```

See what would run, without running anything:

```bash
python orchestrator.py run --dry-run
```

Rehearse a failure and a resume:

```bash
python make_sample_data.py --late-file broken
```

```bash
python orchestrator.py run
```

```bash
python make_sample_data.py --late-file good
```

```bash
python orchestrator.py run --resume
```

Re-run one task and everything after it:

```bash
python orchestrator.py run --from transform
```

Check a pipeline file, list runs, show task status:

```bash
python orchestrator.py validate -p my_pipeline.yaml
```

```bash
python orchestrator.py history
```

```bash
python orchestrator.py status
```

Export the graph for a README, and draw the Gantt chart of a run:

```bash
python orchestrator.py graph --out output/pipeline.mmd
```

```bash
python orchestrator.py chart --run 1 --out images/run_gantt.png
```

Run the tests:

```bash
python -m pytest
```

**Options for `run`:**

| Option | Default | Description |
|---|---|---|
| `-p`, `--pipeline` | `pipeline.yaml` | The pipeline file (all commands accept it) |
| `--dry-run` | off | Print the plan with the reason for each task; run nothing |
| `--force TASK [TASK ...]` | | Re-run these tasks even if up to date (and, as a result, what depends on them) |
| `--from TASK` | | Re-run this task and everything downstream of it |
| `--force-all` | off | Re-run every task |
| `--resume` | off | Re-run only what failed or was skipped in the last run, and what depends on it |
| `--max-parallel N` | from the YAML (4) | How many tasks may run at the same time |
| `-q`, `--quiet` | off | Only the final tree, no live progress lines |

**Fields in the YAML:**

| Field | Meaning |
|---|---|
| `pipeline`, `description`, `max_parallel`, `history_db`, `report_dir`, `defaults` | Pipeline settings; `defaults` can set `retries`, `retry_delay`, `backoff`, `timeout` for every task |
| `name` | Unique task name |
| `call` / `shell` | Exactly one: a Python function `module:function` (modules are found next to the YAML file) or a shell command. `{python}` in a command is replaced by the running Python |
| `params` | Keyword arguments for the function. A function with a `context` parameter also receives its run id, attempt number and its input and output paths |
| `depends_on` | Tasks that must finish first |
| `inputs`, `outputs` | Files the task reads and writes: one path, a list, or `label: path` pairs; inputs may use wildcards such as `data/raw/orders_*.csv`. Output folders are created for you |
| `retries`, `retry_delay`, `backoff`, `timeout` | Retry count, first pause in seconds, pause multiplier, time limit in seconds |
| `run_if` | `weekdays: [Mon, ...]`, `file_exists: path`, `env: NAME` or `NAME=value` |

## Notes and Limits

- **The sample data is generated** by `make_sample_data.py` with a fixed seed: made-up companies, `example.com` addresses, amounts in Rs. Problems are planted on purpose (repeated orders, zero quantities, unknown products and customers, impossible dates), and so are the failures of `fetch_targets` (attempts 1 and 2 always fail, so the retry behaviour is the same on every run). The e-mail is written to `output/outbox/` as an `.eml` file, not sent.
- **Timings vary** from run to run and machine to machine; the numbers above are from one real run on a Windows PC.
- **"Up to date" works on file times and the task definition.** Editing the Python code behind a step does not by itself make the step re-run (list the `.py` file as an input if you want that, or use `--force`). A task with no outputs always runs.
- **Python tasks run in threads** inside one process. That suits tasks that wait on files, databases or the network; heavy pure-Python calculation will not speed up much. A Python task that passes its `timeout` is marked failed, but its thread cannot be stopped from outside and finishes in the background. Shell commands are stopped properly.
- **Resume trusts the last run.** Tasks that finished then are kept even if their input files changed since; a normal run afterwards picks those up.
- It runs one pipeline on one machine when you (or Windows Task Scheduler) start it. There is no built-in scheduler, web UI or distributed workers; that is where Airflow, Prefect or Dagster earn their keep.

## Project Structure

```
mini-pipeline-orchestrator/
├── orchestrator.py          # validation, planning, parallel execution, history, reports, CLI
├── pipeline.yaml            # the example pipeline (11 tasks)
├── example_steps.py         # the example pipeline's steps (pandas, SQLite, Excel, e-mail)
├── make_sample_data.py      # creates data/raw (fixed seed); --late-file to rehearse a failure
├── templates/
│   └── run_report.html      # jinja2 template of the HTML run report
├── data/raw/                # sample order extracts, customer and product masters, targets
├── tests/
│   ├── test_orchestrator.py # 9 tests
│   └── steps_for_tests.py   # tiny tasks used by the tests
├── images/                  # Gantt chart shown in this README
├── requirements.txt
├── README.md
└── LICENSE
```

## Roadmap

- [ ] Hash input file contents (not just times), so a re-saved but unchanged file does not trigger a re-run
- [ ] Run Python tasks in separate processes when asked, so CPU-heavy steps run truly in parallel and timeouts can stop them
- [ ] Send a short summary e-mail or Teams message when a run fails

---

**Author:** [Swaminathan Narayanan](https://www.linkedin.com/in/swaminathan-narayanan-9781a7154/): Data Analytics | Excel & VBA Automation | Python | SQL | Power BI
