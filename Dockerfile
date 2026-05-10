FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
RUN pip install -e .

ENV LINEAGE_DB=/data/lineage.db
VOLUME ["/data"]
EXPOSE 5000

CMD ["python", "-m", "lineage", "serve", "--dags", "examples/etl_pipeline.py", "--port", "5000"]
