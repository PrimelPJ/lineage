"""
lineage.__main__
~~~~~~~~~~~~~~~~
CLI: python -m lineage [run|serve|list]
"""
import argparse
import importlib.util
import os
import sys


def cmd_run(args):
    """Load a DAG file and run a specific DAG."""
    spec = importlib.util.spec_from_file_location("dag_module", args.file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    from lineage.dag import DAG
    from lineage.executor import LocalExecutor
    from lineage.storage import RunStore

    dag = DAG._registry.get(args.dag_id)
    if not dag:
        print(f"Error: DAG '{args.dag_id}' not found in {args.file}")
        print(f"Available: {list(DAG._registry.keys())}")
        sys.exit(1)

    store = RunStore(args.db or "lineage.db")
    executor = LocalExecutor(max_workers=args.workers or 4, store=store)
    dag_run = executor.run(dag)

    print(f"\nStatus: {dag_run.status.value}")
    for tid, ti in dag_run.task_instances.items():
        dur = f"{ti.duration_seconds:.2f}s" if ti.duration_seconds else "—"
        print(f"  {tid:30s} {ti.status.value:20s} {dur}")


def cmd_serve(args):
    """Start the web dashboard."""
    import importlib
    from lineage.storage import RunStore
    from lineage.web.app import create_app

    store = RunStore(args.db or "lineage.db")

    if args.dags:
        for dag_file in args.dags:
            spec = importlib.util.spec_from_file_location("dag_module", dag_file)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)

    app = create_app(store)
    port = args.port or 5000
    print(f"Lineage dashboard running at http://localhost:{port}")
    app.run(host="0.0.0.0", port=port, debug=args.debug)


def cmd_list(args):
    """List all DAGs registered in a file."""
    spec = importlib.util.spec_from_file_location("dag_module", args.file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    from lineage.dag import DAG

    for dag in DAG._registry.values():
        tasks = ", ".join(t.task_id for t in dag.tasks)
        print(f"{dag.dag_id:30s}  tasks=[{tasks}]")


def main():
    parser = argparse.ArgumentParser(prog="lineage", description="Lineage Pipeline CLI")
    sub = parser.add_subparsers(dest="command")

    # run
    p_run = sub.add_parser("run", help="Run a DAG from a file")
    p_run.add_argument("file", help="Path to Python file containing DAG definition")
    p_run.add_argument("dag_id", help="DAG ID to run")
    p_run.add_argument("--workers", type=int, default=4)
    p_run.add_argument("--db", default="lineage.db")

    # serve
    p_serve = sub.add_parser("serve", help="Start the web dashboard")
    p_serve.add_argument("--dags", nargs="*", help="DAG files to load")
    p_serve.add_argument("--port", type=int, default=5000)
    p_serve.add_argument("--db", default="lineage.db")
    p_serve.add_argument("--debug", action="store_true")

    # list
    p_list = sub.add_parser("list", help="List DAGs in a file")
    p_list.add_argument("file", help="Path to DAG file")

    args = parser.parse_args()

    if args.command == "run":
        cmd_run(args)
    elif args.command == "serve":
        cmd_serve(args)
    elif args.command == "list":
        cmd_list(args)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
