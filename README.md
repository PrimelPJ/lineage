# Lineage — Data Pipeline Orchestration

> A lightweight Python data pipeline framework inspired by Apache Airflow — DAGs, parallel execution, retries, XCom, scheduling, and a web dashboard. Zero external dependencies for the core runtime.

[![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=flat&logo=python)](https://python.org)
[![License](https://img.shields.io/badge/license-All%20Rights%20Reserved-red)](LICENSE)

## Architecture

```
┌──────────────────────────────────────────────────────────┐
│                    Lineage Framework                      │
│                                                          │
│   DAG Registry  ──────────────────────────────────────   │
│   (in-process,      dag_id → DAG                         │
│    thread-safe)                                          │
│                                                          │
│   LocalExecutor  ─────────────────────────────────────   │
│   • topological sort (Kahn's algorithm)                  │
│   • ThreadPoolExecutor (configurable workers)            │
│   • dependency gate (waits for upstream)                 │
│   • per-task retry + exponential backoff                 │
│   • XCom backend (in-memory key-value)                   │
│   • cascade failure marking                              │
│                                                          │
│   Scheduler  ──────────────────────────────────────────  │
│   • background thread                                    │
│   • @daily / @hourly / cron expression triggers          │
│                                                          │
│   RunStore (SQLite WAL)  ─────────────────────────────   │
│   • dag_runs + task_instances tables                     │
│   • full run history                                     │
│                                                          │
│   Flask Dashboard  ────────────────────────────────────  │
│   • /  → HTML dashboard                                  │
│   • /api/dags  /api/runs  REST API                       │
│   • POST /api/dags/{id}/trigger                          │
└──────────────────────────────────────────────────────────┘
```

## Features

| Feature | Detail |
|---|---|
| DAG + Task primitives | `@dag.task()` decorator, `>>` operator for wiring |
| Parallel execution | ThreadPoolExecutor respects dependency graph |
| Retry logic | Per-task `retries` + `retry_delay_seconds` |
| XCom | Cross-task data sharing via `ctx.xcom_push/pull` |
| Cascade failure | Upstream failure automatically marks dependents |
| Trigger rules | `all_success` / `all_done` / `one_success` |
| Built-in operators | `PythonOperator`, `BashOperator`, `HttpOperator` |
| Scheduler | `@daily`, `@hourly`, cron strings |
| Persistence | SQLite WAL — full run history |
| Web dashboard | Flask dashboard + REST API at `:5000` |
| CLI | `python -m lineage run / serve / list` |

## Quick Start

```bash
pip install -e ".[dev,cron]"

# Run the built-in ETL example
python examples/etl_pipeline.py

# Or via CLI
python -m lineage run examples/etl_pipeline.py etl_daily

# Start the web dashboard
python -m lineage serve --dags examples/etl_pipeline.py
```

## Defining a Pipeline

```python
from lineage import DAG, LocalExecutor, RunStore

dag = DAG("my_pipeline", description="Daily data processing", schedule="@daily")

@dag.task(retries=2)
def extract(ctx, **kwargs):
    data = fetch_from_api()
    ctx.xcom_push(data)
    return data

@dag.task()
def transform(ctx, **kwargs):
    raw = ctx.xcom_pull("extract")
    return [clean(row) for row in raw]

@dag.task()
def load(ctx, **kwargs):
    rows = ctx.xcom_pull("transform")
    insert_to_db(rows)
    return {"loaded": len(rows)}

# Wire dependencies
extract >> transform >> load

# Run
if __name__ == "__main__":
    store = RunStore("pipeline.db")
    executor = LocalExecutor(max_workers=4, store=store)
    run = executor.run(dag)
    print(run.status)
```

## Operators

```python
from lineage.operators import BashOperator, HttpOperator

# Run a shell command
dump_task = BashOperator(task_id="dump", bash_command="pg_dump mydb > dump.sql", dag=dag)

# HTTP call (retries included)
api_task = HttpOperator(
    task_id="fetch_prices",
    endpoint="https://api.example.com/prices",
    method="GET",
    dag=dag,
    retries=3,
)
```

## Running Tests

```bash
make test
```

## Web Dashboard

Navigate to `http://localhost:5000` after `make serve` to see:
- Registered DAGs with task counts and schedules
- Recent run history with status badges
- Per-task duration breakdowns

## REST API

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/dags` | List all registered DAGs |
| GET | `/api/dags/{dag_id}` | DAG detail + task graph |
| POST | `/api/dags/{dag_id}/trigger` | Trigger a new run |
| GET | `/api/runs` | Run history (filterable) |
| GET | `/api/runs/{run_id}` | Run detail + task instances |
| GET | `/healthz` | Health check |

## License

All Rights Reserved © Primel Jayawardana
