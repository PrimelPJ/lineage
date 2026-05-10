.PHONY: install run-example test serve lint

install:
	pip install -e ".[dev,cron]"

run-example:
	python examples/etl_pipeline.py

test:
	pytest tests/ -v --cov=lineage --cov-report=term-missing

serve:
	python -m lineage serve --dags examples/etl_pipeline.py --debug

cli-run:
	python -m lineage run examples/etl_pipeline.py etl_daily
