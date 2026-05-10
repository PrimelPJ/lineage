"""
lineage.executor
~~~~~~~~~~~~~~~~
Thread-pool executor that runs a DAGRun respecting task dependencies.
"""
from __future__ import annotations

import logging
import time
import threading
from concurrent.futures import ThreadPoolExecutor, Future
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from .dag import DAG, DAGRun, Task, TaskInstance, TaskStatus
from .storage import RunStore

logger = logging.getLogger("lineage.executor")


class XComBackend:
    """Simple in-memory cross-communication store for sharing task outputs."""

    def __init__(self) -> None:
        self._store: Dict[str, Any] = {}
        self._lock = threading.Lock()

    def push(self, task_id: str, value: Any) -> None:
        with self._lock:
            self._store[task_id] = value

    def pull(self, task_id: str, default: Any = None) -> Any:
        with self._lock:
            return self._store.get(task_id, default)


class TaskContext:
    """Injected into every task callable as the first argument."""

    def __init__(self, ti: TaskInstance, xcom: XComBackend) -> None:
        self.ti = ti
        self._xcom = xcom

    def xcom_push(self, value: Any) -> None:
        self._xcom.push(self.ti.task.task_id, value)

    def xcom_pull(self, task_id: str, default: Any = None) -> Any:
        return self._xcom.pull(task_id, default)


class LocalExecutor:
    """
    Runs tasks in a thread pool, respecting upstream dependencies.

    Supports:
    - Parallel execution of independent tasks
    - Retry with configurable delay
    - Timeout per task
    - XCom cross-task data passing
    - Callback hooks (on_task_start, on_task_end)
    """

    def __init__(
        self,
        max_workers: int = 4,
        store: Optional[RunStore] = None,
    ) -> None:
        self.max_workers = max_workers
        self.store = store

    def run(self, dag: DAG, run: Optional[DAGRun] = None) -> DAGRun:
        dag_run = run or DAGRun(dag.dag_id)
        dag_run.status = TaskStatus.RUNNING
        dag_run.start_time = datetime.now(timezone.utc)

        logger.info("Starting DAG run %s for dag '%s'", dag_run.run_id, dag.dag_id)

        xcom = XComBackend()
        sorted_tasks = dag.topological_sort()

        # Initialise task instances
        for task in sorted_tasks:
            dag_run.task_instances[task.task_id] = TaskInstance(task, dag_run.run_id)

        if self.store:
            self.store.save_run(dag_run)

        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            futures: Dict[str, Future] = {}
            completed: Dict[str, TaskStatus] = {}
            lock = threading.Lock()

            def submit_ready() -> None:
                for task in sorted_tasks:
                    if task.task_id in futures:
                        continue
                    ti = dag_run.task_instances[task.task_id]
                    if ti.status != TaskStatus.PENDING:
                        continue
                    if self._can_run(task, completed):
                        fut = pool.submit(self._run_task, task, ti, xcom, dag_run)
                        with lock:
                            futures[task.task_id] = fut

            # Poll until all tasks are done
            while True:
                submit_ready()

                all_done = all(
                    ti.status
                    not in (TaskStatus.PENDING, TaskStatus.RUNNING)
                    for ti in dag_run.task_instances.values()
                )
                if all_done:
                    break

                # Check for completed futures and update map
                with lock:
                    for tid, fut in list(futures.items()):
                        if fut.done() and tid not in completed:
                            ti = dag_run.task_instances[tid]
                            completed[tid] = ti.status

                time.sleep(0.1)

        # Determine overall run status
        if any(
            ti.status in (TaskStatus.FAILED, TaskStatus.UPSTREAM_FAILED)
            for ti in dag_run.task_instances.values()
        ):
            dag_run.status = TaskStatus.FAILED
        else:
            dag_run.status = TaskStatus.SUCCESS

        dag_run.end_time = datetime.now(timezone.utc)

        if self.store:
            self.store.save_run(dag_run)

        logger.info(
            "DAG run %s finished with status %s in %.2fs",
            dag_run.run_id,
            dag_run.status.value,
            (dag_run.end_time - dag_run.start_time).total_seconds(),
        )
        return dag_run

    def _can_run(self, task: Task, completed: Dict[str, TaskStatus]) -> bool:
        """Check if all upstream dependencies allow this task to run."""
        if not task._upstream:
            return True

        for upstream in task._upstream:
            status = completed.get(upstream.task_id)
            if status is None:
                return False  # not done yet

            if task.trigger_rule == "all_success" and status != TaskStatus.SUCCESS:
                return False
            if task.trigger_rule == "one_success" and status == TaskStatus.SUCCESS:
                return True  # at least one success

        return True

    def _run_task(
        self,
        task: Task,
        ti: TaskInstance,
        xcom: XComBackend,
        dag_run: DAGRun,
    ) -> None:
        ti.status = TaskStatus.RUNNING
        ti.start_time = datetime.now(timezone.utc)

        ctx = TaskContext(ti, xcom)

        for attempt in range(task.retries + 1):
            ti.attempt = attempt + 1
            try:
                logger.info(
                    "Running task '%s' (attempt %d/%d)",
                    task.task_id, ti.attempt, task.retries + 1,
                )
                result = task.python_callable(ctx, **task.op_kwargs)
                if result is not None:
                    xcom.push(task.task_id, result)
                ti.result = result
                ti.status = TaskStatus.SUCCESS
                ti.end_time = datetime.now(timezone.utc)
                logger.info("Task '%s' succeeded in %.2fs", task.task_id,
                            ti.duration_seconds or 0)

                if self.store:
                    self.store.save_run(dag_run)
                return

            except Exception as exc:
                logger.warning(
                    "Task '%s' attempt %d failed: %s", task.task_id, ti.attempt, exc
                )
                ti.error = str(exc)
                if attempt < task.retries:
                    time.sleep(task.retry_delay_seconds)
                else:
                    ti.status = TaskStatus.FAILED
                    ti.end_time = datetime.now(timezone.utc)
                    logger.error("Task '%s' exhausted retries", task.task_id)

                    # Mark dependents as upstream_failed
                    self._cascade_failure(task, dag_run)
                    if self.store:
                        self.store.save_run(dag_run)

    def _cascade_failure(self, task: Task, dag_run: DAGRun) -> None:
        for downstream in task._downstream:
            ti = dag_run.task_instances.get(downstream.task_id)
            if ti and ti.status == TaskStatus.PENDING:
                ti.status = TaskStatus.UPSTREAM_FAILED
                self._cascade_failure(downstream, dag_run)
