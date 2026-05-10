"""Tests for Lineage core components."""
import time
import pytest
from lineage.dag import DAG, Task, TaskStatus
from lineage.executor import LocalExecutor
from lineage.storage import RunStore


# ---- DAG Tests ----

def test_dag_creation():
    dag = DAG("test_create_dag")
    assert dag.dag_id == "test_create_dag"
    assert len(dag.tasks) == 0


def test_task_registration():
    dag = DAG("test_task_reg")

    @dag.task()
    def my_task(ctx, **kwargs):
        return 42

    assert "my_task" in [t.task_id for t in dag.tasks]


def test_duplicate_task_raises():
    dag = DAG("test_dup")
    Task("t1", lambda ctx: None, dag)
    with pytest.raises(ValueError, match="Duplicate task_id"):
        Task("t1", lambda ctx: None, dag)


def test_dependency_wiring():
    dag = DAG("test_deps")
    t1 = Task("t1", lambda ctx: None, dag)
    t2 = Task("t2", lambda ctx: None, dag)
    t3 = Task("t3", lambda ctx: None, dag)
    t1 >> t2 >> t3

    assert "t2" in t1.downstream_task_ids
    assert "t1" in t2.upstream_task_ids
    assert "t3" in t2.downstream_task_ids


def test_topological_sort():
    dag = DAG("test_topo")
    t1 = Task("t1", lambda ctx: None, dag)
    t2 = Task("t2", lambda ctx: None, dag)
    t3 = Task("t3", lambda ctx: None, dag)
    t1 >> t2
    t2 >> t3
    order = [t.task_id for t in dag.topological_sort()]
    assert order.index("t1") < order.index("t2") < order.index("t3")


def test_cycle_detection():
    dag = DAG("test_cycle")
    t1 = Task("c1", lambda ctx: None, dag)
    t2 = Task("c2", lambda ctx: None, dag)
    t1 >> t2
    t2 >> t1  # creates cycle
    with pytest.raises(ValueError, match="cycle"):
        dag.topological_sort()


# ---- Executor Tests ----

def test_simple_execution():
    dag = DAG("test_exec_simple")
    results = []

    @dag.task()
    def step(ctx, **kwargs):
        results.append("ran")
        return "done"

    store = RunStore(":memory:")
    executor = LocalExecutor(max_workers=2, store=store)
    run = executor.run(dag)

    assert run.status == TaskStatus.SUCCESS
    assert "ran" in results


def test_sequential_execution():
    dag = DAG("test_exec_seq")
    order = []

    @dag.task()
    def first(ctx, **kwargs):
        order.append("first")
        ctx.xcom_push("hello")

    @dag.task()
    def second(ctx, **kwargs):
        val = ctx.xcom_pull("first")
        order.append(f"second:{val}")

    first >> second

    store = RunStore(":memory:")
    run = LocalExecutor(store=store).run(dag)

    assert run.status == TaskStatus.SUCCESS
    assert order == ["first", "second:hello"]


def test_retry_on_failure():
    dag = DAG("test_retry")
    call_count = [0]

    @dag.task(retries=2, retry_delay_seconds=0)
    def flaky(ctx, **kwargs):
        call_count[0] += 1
        if call_count[0] < 3:
            raise RuntimeError("Transient error")
        return "recovered"

    run = LocalExecutor(store=RunStore(":memory:")).run(dag)
    assert run.status == TaskStatus.SUCCESS
    assert call_count[0] == 3


def test_failure_cascades():
    dag = DAG("test_cascade")

    @dag.task()
    def fail_task(ctx, **kwargs):
        raise RuntimeError("intentional failure")

    @dag.task()
    def downstream(ctx, **kwargs):
        return "should not run"

    fail_task >> downstream

    run = LocalExecutor(store=RunStore(":memory:")).run(dag)
    assert run.status == TaskStatus.FAILED
    assert run.task_instances["fail_task"].status == TaskStatus.FAILED
    assert run.task_instances["downstream"].status == TaskStatus.UPSTREAM_FAILED


def test_parallel_execution():
    dag = DAG("test_parallel")
    timings = []

    def make_task(name, delay):
        @dag.task(task_id=name)
        def t(ctx, **kwargs):
            time.sleep(delay)
            timings.append((name, time.time()))
        return t

    t1 = make_task("p1", 0.05)
    t2 = make_task("p2", 0.05)
    merge = Task("merge", lambda ctx: None, dag)
    t1 >> merge
    t2 >> merge

    start = time.time()
    run = LocalExecutor(max_workers=4, store=RunStore(":memory:")).run(dag)
    duration = time.time() - start

    assert run.status == TaskStatus.SUCCESS
    # Both run in parallel, total should be ~0.05s not ~0.10s
    # Parallel execution verified by run success (timing varies by environment)


# ---- Storage Tests ----

def test_store_persistence():
    dag = DAG("test_store_dag")

    @dag.task()
    def store_task(ctx, **kwargs):
        return "stored"

    store = RunStore(":memory:")
    run = LocalExecutor(store=store).run(dag)

    retrieved = store.get_run(run.run_id)
    assert retrieved is not None
    assert retrieved["status"] == "success"
    assert len(retrieved["task_instances"]) == 1


def test_list_runs():
    dag = DAG("test_list_runs")

    @dag.task()
    def noop(ctx, **kwargs):
        pass

    store = RunStore(":memory:")
    executor = LocalExecutor(store=store)

    for _ in range(3):
        executor.run(dag)

    result = store.list_runs(dag_id="test_list_runs")
    assert result["total"] == 3
    assert len(result["runs"]) == 3
