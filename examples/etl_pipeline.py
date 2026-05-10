"""
examples/etl_pipeline.py
~~~~~~~~~~~~~~~~~~~~~~~~
End-to-end ETL example using Lineage.

Pipeline shape:
    extract_users
    extract_orders
         |    |
    transform_users  transform_orders
              \         /
             merge_and_load
                  |
             send_report
"""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import time
import json
import random
from lineage import DAG, LocalExecutor, RunStore

# ---- DAG definition ----------------------------------------

dag = DAG(
    dag_id="etl_daily",
    description="Extract, transform, and load daily user + order data",
    schedule="@daily",
    tags=["etl", "production"],
)

# ---- Tasks --------------------------------------------------

@dag.task(retries=2, retry_delay_seconds=2)
def extract_users(ctx, **kwargs):
    """Simulate pulling users from a database."""
    print("[extract_users] Fetching users from DB...")
    time.sleep(0.1)
    users = [{"id": i, "name": f"User {i}", "email": f"user{i}@example.com"} for i in range(1, 101)]
    ctx.xcom_push(users)
    print(f"[extract_users] Extracted {len(users)} users")
    return users


@dag.task(retries=2, retry_delay_seconds=2)
def extract_orders(ctx, **kwargs):
    """Simulate pulling orders from an API."""
    print("[extract_orders] Fetching orders from API...")
    time.sleep(0.1)
    orders = [
        {"id": i, "user_id": random.randint(1, 100), "amount": round(random.uniform(5, 500), 2)}
        for i in range(1, 501)
    ]
    ctx.xcom_push(orders)
    print(f"[extract_orders] Extracted {len(orders)} orders")
    return orders


@dag.task()
def transform_users(ctx, **kwargs):
    """Normalise and validate user records."""
    users = ctx.xcom_pull("extract_users")
    if not users:
        raise ValueError("No users data in XCom")
    transformed = [
        {**u, "email": u["email"].lower(), "source": "db"}
        for u in users
        if "@" in u.get("email", "")
    ]
    print(f"[transform_users] {len(transformed)} users passed validation")
    return transformed


@dag.task()
def transform_orders(ctx, **kwargs):
    """Aggregate orders by user."""
    orders = ctx.xcom_pull("extract_orders")
    if not orders:
        raise ValueError("No orders data in XCom")
    agg: dict = {}
    for order in orders:
        uid = order["user_id"]
        agg.setdefault(uid, {"user_id": uid, "order_count": 0, "total_spent": 0.0})
        agg[uid]["order_count"] += 1
        agg[uid]["total_spent"] = round(agg[uid]["total_spent"] + order["amount"], 2)
    result = list(agg.values())
    print(f"[transform_orders] Aggregated orders for {len(result)} users")
    return result


@dag.task(retries=1)
def merge_and_load(ctx, **kwargs):
    """Join user profiles with their order summaries and 'load' to data warehouse."""
    users = ctx.xcom_pull("transform_users") or []
    order_summaries = ctx.xcom_pull("transform_orders") or []

    by_user_id = {s["user_id"]: s for s in order_summaries}
    merged = []
    for user in users:
        summary = by_user_id.get(user["id"], {"order_count": 0, "total_spent": 0.0})
        merged.append({**user, **summary})

    print(f"[merge_and_load] Loaded {len(merged)} enriched user records to warehouse")
    return {"loaded": len(merged)}


@dag.task()
def send_report(ctx, **kwargs):
    """Email a summary report (simulated)."""
    result = ctx.xcom_pull("merge_and_load")
    loaded = result.get("loaded", 0) if result else 0
    report = {"pipeline": "etl_daily", "records_loaded": loaded, "status": "success"}
    print(f"[send_report] Report sent: {json.dumps(report)}")
    return report


# ---- Dependency wiring -------------------------------------

extract_users >> transform_users
extract_orders >> transform_orders
transform_users >> merge_and_load
transform_orders >> merge_and_load
merge_and_load >> send_report

# ---- Run ---------------------------------------------------

if __name__ == "__main__":
    store = RunStore("lineage_etl_example.db")
    executor = LocalExecutor(max_workers=4, store=store)

    print("=" * 60)
    print(f"Running DAG: {dag.dag_id}")
    print(f"Tasks:       {[t.task_id for t in dag.tasks]}")
    print("=" * 60)

    dag_run = executor.run(dag)

    print("\n" + "=" * 60)
    print(f"Run ID:  {dag_run.run_id}")
    print(f"Status:  {dag_run.status.value}")
    print()
    for tid, ti in dag_run.task_instances.items():
        duration = f"{ti.duration_seconds:.2f}s" if ti.duration_seconds else "N/A"
        print(f"  {tid:25s}  {ti.status.value:15s}  {duration}")
    print("=" * 60)
