"""
lineage.scheduler
~~~~~~~~~~~~~~~~~
Background scheduler that triggers DAGs on a cron-like schedule.
"""
from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from .dag import DAG
from .executor import LocalExecutor
from .storage import RunStore

logger = logging.getLogger("lineage.scheduler")


def _next_run_due(schedule: str, last_run: Optional[datetime]) -> bool:
    """
    Minimal schedule evaluator: supports '@hourly', '@daily', '@weekly',
    and cron strings (requires croniter if installed).
    """
    now = datetime.now(timezone.utc)
    if last_run is None:
        return True

    elapsed = (now - last_run).total_seconds()

    simple_map = {
        "@hourly": 3600,
        "@daily": 86400,
        "@weekly": 604800,
        "@monthly": 2592000,
    }

    if schedule in simple_map:
        return elapsed >= simple_map[schedule]

    # Try croniter if available
    try:
        from croniter import croniter  # type: ignore
        cron = croniter(schedule, last_run)
        return cron.get_next(datetime) <= now
    except ImportError:
        logger.warning("croniter not installed; schedule '%s' not evaluated", schedule)
        return False


class Scheduler:
    """Polls registered DAGs and triggers runs according to their schedule."""

    def __init__(
        self,
        store: RunStore,
        executor: Optional[LocalExecutor] = None,
        poll_interval: float = 30.0,
    ) -> None:
        self.store = store
        self.executor = executor or LocalExecutor(store=store)
        self.poll_interval = poll_interval
        self._last_run: Dict[str, Optional[datetime]] = {}
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()
        logger.info("Lineage scheduler started (poll every %.0fs)", self.poll_interval)

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=10)
        logger.info("Lineage scheduler stopped")

    def _loop(self) -> None:
        while not self._stop_event.is_set():
            self._tick()
            self._stop_event.wait(self.poll_interval)

    def _tick(self) -> None:
        for dag_id, dag in DAG._registry.items():
            if not dag.schedule:
                continue
            last = self._last_run.get(dag_id)
            if _next_run_due(dag.schedule, last):
                self._last_run[dag_id] = datetime.now(timezone.utc)
                threading.Thread(
                    target=self._trigger,
                    args=(dag,),
                    daemon=True,
                ).start()

    def _trigger(self, dag: DAG) -> None:
        logger.info("Scheduler triggering DAG '%s'", dag.dag_id)
        try:
            self.executor.run(dag)
        except Exception as exc:
            logger.error("Scheduled run of '%s' failed: %s", dag.dag_id, exc)
