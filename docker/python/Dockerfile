# One image for all of the team's Python code: the puller, the Kafka loader and consumer,
# the dashboard and the scorer. docker-compose.yml mounts the repo at /app, so code edits
# need no rebuild; rebuild only after changing a requirements.txt.
# Python 3.11: cassandra-driver needs no extra event-loop library on it.
FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HOME=/tmp

COPY requirements.txt requirements-root.txt
COPY ingestion/requirements.txt requirements-ingestion.txt
COPY streaming/requirements.txt requirements-streaming.txt
COPY dashboard/requirements.txt requirements-dashboard.txt
COPY spark-jobs/requirements.txt requirements-spark-jobs.txt
RUN pip install -r requirements-root.txt -r requirements-ingestion.txt -r requirements-streaming.txt \
        -r requirements-dashboard.txt -r requirements-spark-jobs.txt \
    && rm requirements-*.txt
