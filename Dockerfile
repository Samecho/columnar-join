FROM python:3.12-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends linux-perf && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir cmake==3.31.6 pyarrow==26.0.1 duckdb==1.4.1 matplotlib==3.10.3
WORKDIR /work
