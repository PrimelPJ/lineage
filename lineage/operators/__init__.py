"""
lineage.operators
~~~~~~~~~~~~~~~~~
Built-in operator types that wrap common task patterns.
"""
from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional
from ..dag import DAG, Task


class PythonOperator(Task):
    """Run any Python callable as a task."""

    def __init__(
        self,
        task_id: str,
        python_callable: Callable[..., Any],
        dag: DAG,
        op_kwargs: Optional[Dict[str, Any]] = None,
        retries: int = 0,
        retry_delay_seconds: int = 5,
        **kwargs,
    ) -> None:
        super().__init__(
            task_id=task_id,
            python_callable=python_callable,
            dag=dag,
            op_kwargs=op_kwargs or {},
            retries=retries,
            retry_delay_seconds=retry_delay_seconds,
            **kwargs,
        )


class BashOperator(Task):
    """Execute a shell command as a task."""

    def __init__(
        self,
        task_id: str,
        bash_command: str,
        dag: DAG,
        env: Optional[Dict[str, str]] = None,
        retries: int = 0,
        **kwargs,
    ) -> None:
        import subprocess
        import os

        def run_bash(ctx, **_):
            merged_env = {**os.environ, **(env or {})}
            result = subprocess.run(
                bash_command,
                shell=True,
                capture_output=True,
                text=True,
                env=merged_env,
            )
            if result.returncode != 0:
                raise RuntimeError(
                    f"Bash command failed (exit {result.returncode}): {result.stderr}"
                )
            return result.stdout.strip()

        super().__init__(
            task_id=task_id,
            python_callable=run_bash,
            dag=dag,
            retries=retries,
            **kwargs,
        )


class HttpOperator(Task):
    """Make an HTTP request and push the response as XCom."""

    def __init__(
        self,
        task_id: str,
        endpoint: str,
        method: str = "GET",
        headers: Optional[Dict[str, str]] = None,
        data: Optional[Any] = None,
        dag: Optional[DAG] = None,
        retries: int = 2,
        retry_delay_seconds: int = 10,
        timeout: int = 30,
        **kwargs,
    ) -> None:
        import urllib.request
        import urllib.error
        import json as _json

        def http_call(ctx, **_):
            body = _json.dumps(data).encode() if data else None
            req = urllib.request.Request(
                endpoint,
                data=body,
                headers=headers or {},
                method=method.upper(),
            )
            if body:
                req.add_header("Content-Type", "application/json")
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    text = resp.read().decode()
                    try:
                        return _json.loads(text)
                    except _json.JSONDecodeError:
                        return text
            except urllib.error.HTTPError as e:
                raise RuntimeError(f"HTTP {e.code} from {endpoint}: {e.read().decode()}")

        assert dag is not None, "HttpOperator requires dag="

        super().__init__(
            task_id=task_id,
            python_callable=http_call,
            dag=dag,
            retries=retries,
            retry_delay_seconds=retry_delay_seconds,
            **kwargs,
        )


class BranchOperator(Task):
    """
    A task that returns the task_id(s) to execute next,
    skipping all other downstream tasks.
    """

    def __init__(
        self,
        task_id: str,
        python_callable: Callable[..., Any],
        dag: DAG,
        **kwargs,
    ) -> None:
        super().__init__(
            task_id=task_id,
            python_callable=python_callable,
            dag=dag,
            trigger_rule="all_success",
            **kwargs,
        )
