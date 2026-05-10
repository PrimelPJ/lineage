"""
lineage.storage
~~~~~~~~~~~~~~~
SQLite-backed persistence for DAG runs and task instances.
"""
from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from .dag import DAGRun, TaskInstance, TaskStatus


class RunStore:
    """Thread-safe SQLite storage for pipeline run history."""

    SCHEMA = """
    CREATE TABLE IF NOT EXISTS dag_runs (
        run_id      TEXT PRIMARY KEY,
        dag_id      TEXT NOT NULL,
        status      TEXT NOT NULL,
        start_time  TEXT,
        end_time    TEXT,
        metadata    TEXT NOT NULL DEFAULT '{}'
    );
    CREATE TABLE IF NOT EXISTS task_instances (
        id              TEXT PRIMARY KEY,
        run_id          TEXT NOT NULL REFERENCES dag_runs(run_id),
        task_id         TEXT NOT NULL,
        dag_id          TEXT NOT NULL,
        status          TEXT NOT NULL,
        attempt         INTEGER NOT NULL DEFAULT 0,
        start_time      TEXT,
        end_time        TEXT,
        duration_sec    REAL,
        error           TEXT,
        UNIQUE(run_id, task_id)
    );
    CREATE INDEX IF NOT EXISTS idx_runs_dag_id  ON dag_runs(dag_id);
    CREATE INDEX IF NOT EXISTS idx_runs_status  ON dag_runs(status);
    CREATE INDEX IF NOT EXISTS idx_ti_run_id    ON task_instances(run_id);
    """

    def __init__(self, db_path: str = "lineage.db") -> None:
        self._db_path = db_path
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(self.SCHEMA)
        self._conn.commit()

    def save_run(self, dag_run: DAGRun) -> None:
        with self._lock:
            self._conn.execute(
                """INSERT OR REPLACE INTO dag_runs
                   (run_id, dag_id, status, start_time, end_time)
                   VALUES (?, ?, ?, ?, ?)""",
                (
                    dag_run.run_id,
                    dag_run.dag_id,
                    dag_run.status.value,
                    dag_run.start_time.isoformat() if dag_run.start_time else None,
                    dag_run.end_time.isoformat() if dag_run.end_time else None,
                ),
            )
            for ti in dag_run.task_instances.values():
                self._conn.execute(
                    """INSERT OR REPLACE INTO task_instances
                       (id, run_id, task_id, dag_id, status, attempt,
                        start_time, end_time, duration_sec, error)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        ti.id,
                        dag_run.run_id,
                        ti.task.task_id,
                        dag_run.dag_id,
                        ti.status.value,
                        ti.attempt,
                        ti.start_time.isoformat() if ti.start_time else None,
                        ti.end_time.isoformat() if ti.end_time else None,
                        ti.duration_seconds,
                        ti.error,
                    ),
                )
            self._conn.commit()

    def get_run(self, run_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM dag_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            if not row:
                return None
            result = dict(row)
            result["task_instances"] = self._get_task_instances(run_id)
            return result

    def list_runs(
        self,
        dag_id: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> Dict[str, Any]:
        where, args = ["1=1"], []
        if dag_id:
            where.append("dag_id=?"); args.append(dag_id)
        if status:
            where.append("status=?"); args.append(status)

        total = self._conn.execute(
            "SELECT COUNT(*) FROM dag_runs WHERE " + " AND ".join(where), args
        ).fetchone()[0]

        rows = self._conn.execute(
            "SELECT * FROM dag_runs WHERE "
            + " AND ".join(where)
            + " ORDER BY start_time DESC LIMIT ? OFFSET ?",
            args + [limit, offset],
        ).fetchall()

        return {
            "runs": [dict(r) for r in rows],
            "total": total,
            "limit": limit,
            "offset": offset,
        }

    def _get_task_instances(self, run_id: str) -> List[Dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM task_instances WHERE run_id=?", (run_id,)
        ).fetchall()
        return [dict(r) for r in rows]

    def close(self) -> None:
        self._conn.close()
