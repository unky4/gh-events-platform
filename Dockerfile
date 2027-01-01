# syntax=docker/dockerfile:1
# Two images from one file (ADR-0031). Fargate caches nothing and pulls the image on every run, so the hourly job
# gets a slim image and only the daily job carries Java, Spark and dbt. Both public on GHCR, with no secrets inside:
# credentials come from the task role at run time.
#   docker build --target raw  -t gh-events-raw .
#   docker build --target lake -t gh-events-lake .

FROM python:3.12-slim-bookworm AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN useradd --create-home --uid 10001 app
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src

# --- raw-hourly: the ingest is standard library only, plus boto3 for S3 -----------------------------------------
FROM base AS raw
RUN pip install --no-deps . && pip install "boto3>=1.40"
USER app
CMD ["gh-ingest", "live"]

# --- lake-daily: Spark (Java 17), the Iceberg/AWS jars, dbt ------------------------------------------------------
FROM base AS lake
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
RUN pip install ".[cloud,gold]"
# dbt writes target/ and logs/ inside the project: root-owned, dbt exits 1 without a word.
COPY --chown=app:app dbt ./dbt
ENV GH_DBT_DIR=/app/dbt GH_SPARK_TMP=/tmp/spark GH_CATALOG_TYPE=glue AWS_REGION=eu-west-2
USER app
# Resolve the Spark packages now, into the image (~/.ivy2.5.2), instead of downloading ~150 MB on every run.
# Building the session doesn't contact AWS: the Glue catalog connects on first use.
# Three attempts: Maven Central sometimes refuses a burst of CI downloads for a moment (seen 2027-01-01).
RUN for attempt in 1 2 3; do \
      python -c "from gh_events.bronze.spark import build_session as b; \
b('s3://prefetch/lakehouse', master='local[1]', driver_memory='512m', local_dir=__import__('pathlib').Path('/tmp/spark')).stop()" \
      && exit 0; echo "jar prefetch failed (attempt $attempt), retrying in 20 s"; sleep 20; \
    done; exit 1
CMD ["gh-cloud-daily"]
