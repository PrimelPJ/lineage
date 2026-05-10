"""
lineage.web.app
~~~~~~~~~~~~~~~
Minimal Flask REST API + dashboard for inspecting DAG runs.
"""
from __future__ import annotations

import json
from typing import Optional

from flask import Flask, jsonify, request, render_template_string

from ..dag import DAG
from ..executor import LocalExecutor
from ..storage import RunStore

DASHBOARD_TEMPLATE = """
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>Lineage — Pipeline Dashboard</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: 'Segoe UI', sans-serif; background: #0f172a; color: #e2e8f0; padding: 2rem; }
    h1 { font-size: 1.75rem; margin-bottom: 1.5rem; color: #f8fafc; }
    h2 { font-size: 1.1rem; margin: 1.5rem 0 0.75rem; color: #94a3b8; text-transform: uppercase; letter-spacing: .05em; }
    .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(300px, 1fr)); gap: 1rem; }
    .card { background: #1e293b; border-radius: 8px; padding: 1.25rem; border: 1px solid #334155; }
    .card h3 { font-size: 1rem; margin-bottom: .5rem; color: #f1f5f9; }
    .badge { display: inline-block; padding: 2px 8px; border-radius: 9999px; font-size: .75rem; font-weight: 600; margin-left: .5rem; }
    .badge-success { background: #166534; color: #bbf7d0; }
    .badge-failed  { background: #7f1d1d; color: #fecaca; }
    .badge-running { background: #1e40af; color: #bfdbfe; }
    .badge-pending { background: #374151; color: #9ca3af; }
    table { width: 100%; border-collapse: collapse; margin-top: .5rem; }
    th, td { text-align: left; padding: .5rem; font-size: .875rem; border-bottom: 1px solid #334155; }
    th { color: #64748b; }
    a { color: #60a5fa; text-decoration: none; }
    .mono { font-family: monospace; font-size: .8rem; color: #94a3b8; }
  </style>
</head>
<body>
  <h1>⚡ Lineage Pipeline Dashboard</h1>

  <h2>Registered DAGs ({{ dags|length }})</h2>
  <div class="grid">
    {% for dag in dags %}
    <div class="card">
      <h3>{{ dag.dag_id }}
        {% if dag.schedule %}
          <span class="badge badge-running">{{ dag.schedule }}</span>
        {% endif %}
      </h3>
      <p style="font-size:.85rem;color:#64748b;margin-bottom:.5rem">{{ dag.description or 'No description' }}</p>
      <p class="mono">{{ dag.task_count }} task{% if dag.task_count != 1 %}s{% endif %}</p>
      {% for tag in dag.tags %}
        <span class="badge badge-pending">{{ tag }}</span>
      {% endfor %}
    </div>
    {% endfor %}
  </div>

  <h2>Recent Runs</h2>
  <div class="card">
    <table>
      <thead>
        <tr><th>Run ID</th><th>DAG</th><th>Status</th><th>Start</th><th>Duration</th></tr>
      </thead>
      <tbody>
        {% for run in runs %}
        <tr>
          <td class="mono"><a href="/api/runs/{{ run.run_id }}">{{ run.run_id[:24] }}…</a></td>
          <td>{{ run.dag_id }}</td>
          <td><span class="badge badge-{{ run.status }}">{{ run.status }}</span></td>
          <td class="mono">{{ run.start_time or '—' }}</td>
          <td class="mono">{{ run.duration or '—' }}</td>
        </tr>
        {% endfor %}
      </tbody>
    </table>
  </div>
</body>
</html>
"""


def create_app(store: RunStore, executor: Optional[LocalExecutor] = None) -> Flask:
    app = Flask("lineage")
    exec_ = executor or LocalExecutor(store=store)

    # ---- Dashboard ----

    @app.get("/")
    def index():
        dags = [d.to_dict() for d in DAG._registry.values()]
        result = store.list_runs(limit=20)
        runs = result["runs"]
        for r in runs:
            if r.get("start_time") and r.get("end_time"):
                from datetime import datetime
                s = datetime.fromisoformat(r["start_time"])
                e = datetime.fromisoformat(r["end_time"])
                r["duration"] = f"{(e - s).total_seconds():.1f}s"
            else:
                r["duration"] = None
        return render_template_string(DASHBOARD_TEMPLATE, dags=dags, runs=runs)

    # ---- REST API ----

    @app.get("/api/dags")
    def list_dags():
        return jsonify([d.to_dict() for d in DAG._registry.values()])

    @app.get("/api/dags/<dag_id>")
    def get_dag(dag_id: str):
        dag = DAG._registry.get(dag_id)
        if not dag:
            return jsonify({"error": f"DAG '{dag_id}' not found"}), 404
        return jsonify(dag.to_dict())

    @app.post("/api/dags/<dag_id>/trigger")
    def trigger_dag(dag_id: str):
        dag = DAG._registry.get(dag_id)
        if not dag:
            return jsonify({"error": f"DAG '{dag_id}' not found"}), 404
        import threading
        run_container: dict = {}

        def run():
            run_container["run"] = exec_.run(dag)

        t = threading.Thread(target=run, daemon=True)
        t.start()
        t.join(timeout=0.1)  # Fire and return

        # Return placeholder run info
        return jsonify({"message": f"DAG '{dag_id}' triggered", "dag_id": dag_id}), 202

    @app.get("/api/runs")
    def list_runs():
        dag_id = request.args.get("dag_id")
        status = request.args.get("status")
        limit = int(request.args.get("limit", 50))
        offset = int(request.args.get("offset", 0))
        return jsonify(store.list_runs(dag_id=dag_id, status=status, limit=limit, offset=offset))

    @app.get("/api/runs/<run_id>")
    def get_run(run_id: str):
        run = store.get_run(run_id)
        if not run:
            return jsonify({"error": f"Run '{run_id}' not found"}), 404
        return jsonify(run)

    @app.get("/healthz")
    def healthz():
        return jsonify({"status": "ok"})

    return app
