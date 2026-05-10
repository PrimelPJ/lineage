"""
lineage.dag
~~~~~~~~~~~
Defines the DAG (Directed Acyclic Graph) and Task primitives.
"""
from __future__ import annotations

import uuid
import threading
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set


class TaskStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"
    UPSTREAM_FAILED = "upstream_failed"


class TaskInstance:
    """A single execution of a Task within a DAGRun."""

    def __init__(self, task: "Task", run_id: str) -> None:
        self.id = str(uuid.uuid4())
        self.task = task
        self.run_id = run_id
        self.status = TaskStatus.PENDING
        self.start_time: Optional[datetime] = None
        self.end_time: Optional[datetime] = None
        self.error: Optional[str] = None
        self.result: Any = None
        self.attempt = 0

    @property
    def duration_seconds(self) -> Optional[float]:
        if self.start_time and self.end_time:
            return (self.end_time - self.start_time).total_seconds()
        return None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "task_id": self.task.task_id,
            "run_id": self.run_id,
            "status": self.status.value,
            "attempt": self.attempt,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "duration_seconds": self.duration_seconds,
            "error": self.error,
        }


class Task:
    """
    A node in a DAG. Wraps a callable with retry logic and dependency tracking.
    """

    def __init__(
        self,
        task_id: str,
        python_callable: Callable[..., Any],
        dag: "DAG",
        retries: int = 0,
        retry_delay_seconds: int = 5,
        timeout_seconds: Optional[int] = None,
        op_kwargs: Optional[Dict[str, Any]] = None,
        trigger_rule: str = "all_success",
    ) -> None:
        self.task_id = task_id
        self.python_callable = python_callable
        self.dag = dag
        self.retries = retries
        self.retry_delay_seconds = retry_delay_seconds
        self.timeout_seconds = timeout_seconds
        self.op_kwargs = op_kwargs or {}
        self.trigger_rule = trigger_rule  # all_success | all_done | one_success
        self._upstream: Set["Task"] = set()
        self._downstream: Set["Task"] = set()

        dag.add_task(self)

    def set_upstream(self, task: "Task") -> "Task":
        self._upstream.add(task)
        task._downstream.add(self)
        return self

    def set_downstream(self, task: "Task") -> "Task":
        self._downstream.add(task)
        task._upstream.add(self)
        return self

    # Operator overloads for ergonomic dependency declaration
    def __rshift__(self, other: "Task") -> "Task":
        self.set_downstream(other)
        return other

    def __lshift__(self, other: "Task") -> "Task":
        return self.set_upstream(other)

    @property
    def upstream_task_ids(self) -> List[str]:
        return [t.task_id for t in self._upstream]

    @property
    def downstream_task_ids(self) -> List[str]:
        return [t.task_id for t in self._downstream]

    def __repr__(self) -> str:
        return f"<Task: {self.task_id}>"


class DAGRun:
    """Represents a single execution run of a DAG."""

    def __init__(self, dag_id: str, run_id: Optional[str] = None) -> None:
        self.run_id = run_id or f"{dag_id}__{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}__{uuid.uuid4().hex[:8]}"
        self.dag_id = dag_id
        self.status = TaskStatus.PENDING
        self.start_time: Optional[datetime] = None
        self.end_time: Optional[datetime] = None
        self.task_instances: Dict[str, TaskInstance] = {}

    def to_dict(self) -> Dict[str, Any]:
        return {
            "run_id": self.run_id,
            "dag_id": self.dag_id,
            "status": self.status.value,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "task_instances": {k: v.to_dict() for k, v in self.task_instances.items()},
        }


class DAG:
    """
    A Directed Acyclic Graph of Tasks with topological execution ordering.

    Usage::

        dag = DAG("my_pipeline", description="Process daily data")

        @dag.task(retries=2)
        def extract(**kwargs):
            return fetch_data()

        @dag.task()
        def transform(**kwargs):
            return process(kwargs["ti"].xcom_pull("extract"))

        extract >> transform
    """

    # Global registry — one DAG per id
    _registry: Dict[str, "DAG"] = {}
    _lock = threading.Lock()

    def __init__(
        self,
        dag_id: str,
        description: str = "",
        schedule: Optional[str] = None,
        default_args: Optional[Dict[str, Any]] = None,
        tags: Optional[List[str]] = None,
    ) -> None:
        self.dag_id = dag_id
        self.description = description
        self.schedule = schedule
        self.default_args = default_args or {}
        self.tags = tags or []
        self._tasks: Dict[str, Task] = {}
        self._created_at = datetime.now(timezone.utc)

        with DAG._lock:
            DAG._registry[dag_id] = self

    def task(
        self,
        task_id: Optional[str] = None,
        retries: int = 0,
        retry_delay_seconds: int = 5,
        timeout_seconds: Optional[int] = None,
        op_kwargs: Optional[Dict[str, Any]] = None,
        trigger_rule: str = "all_success",
    ) -> Callable:
        """Decorator to register a function as a Task in this DAG."""
        def decorator(fn: Callable) -> Task:
            tid = task_id or fn.__name__
            return Task(
                task_id=tid,
                python_callable=fn,
                dag=self,
                retries=retries,
                retry_delay_seconds=retry_delay_seconds,
                timeout_seconds=timeout_seconds,
                op_kwargs=op_kwargs,
                trigger_rule=trigger_rule,
            )
        return decorator

    def add_task(self, task: Task) -> None:
        if task.task_id in self._tasks:
            raise ValueError(f"Duplicate task_id '{task.task_id}' in DAG '{self.dag_id}'")
        self._tasks[task.task_id] = task

    def get_task(self, task_id: str) -> Task:
        if task_id not in self._tasks:
            raise KeyError(f"Task '{task_id}' not in DAG '{self.dag_id}'")
        return self._tasks[task_id]

    def topological_sort(self) -> List[Task]:
        """Kahn's algorithm — raises if a cycle is detected."""
        in_degree = {t: len(t._upstream) for t in self._tasks.values()}
        queue = [t for t, d in in_degree.items() if d == 0]
        order: List[Task] = []

        while queue:
            task = queue.pop(0)
            order.append(task)
            for downstream in task._downstream:
                in_degree[downstream] -= 1
                if in_degree[downstream] == 0:
                    queue.append(downstream)

        if len(order) != len(self._tasks):
            raise ValueError(f"DAG '{self.dag_id}' contains a cycle")

        return order

    @property
    def tasks(self) -> List[Task]:
        return list(self._tasks.values())

    def to_dict(self) -> Dict[str, Any]:
        return {
            "dag_id": self.dag_id,
            "description": self.description,
            "schedule": self.schedule,
            "tags": self.tags,
            "task_count": len(self._tasks),
            "tasks": [
                {
                    "task_id": t.task_id,
                    "upstream": t.upstream_task_ids,
                    "downstream": t.downstream_task_ids,
                    "retries": t.retries,
                }
                for t in self._tasks.values()
            ],
            "created_at": self._created_at.isoformat(),
        }

    def __repr__(self) -> str:
        return f"<DAG: {self.dag_id} tasks={len(self._tasks)}>"
