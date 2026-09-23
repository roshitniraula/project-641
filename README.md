# Polymarket Market Surveillance Dashboard

CIS 641 Big Data Platform Project (Fall 2026). A platform that ingests live Polymarket trade data, flags statistically anomalous trading windows, and presents them on a dashboard for review.

**Framing:** this system flags *statistically unusual* trading activity — it does not and cannot prove market manipulation. There is no labeled ground-truth dataset to validate against, so this is a surveillance/review tool, not a fraud-detection tool. Keep that framing consistent in any docs, diagrams, or presentation material.

## Architecture

```
Polymarket Gamma API (poll on schedule, e.g. every 30s)
        │
        ▼
Kafka topic: polymarket-trades
        │
        ▼
Consumer → Cassandra (raw trade log, partitioned by market)
        │
        ▼
Spark batch job (runs periodically, not per-event):
  - pulls recent trades from Cassandra
  - joins market metadata from MySQL
  - buckets trades into time windows per market
  - computes window features, runs K-means
  - writes flagged windows back to MySQL
        │
        ▼
Dashboard reads flagged_windows table from MySQL
```

Full rationale for these choices (why Kafka despite low volume, why K-means over GMM, how anomaly scoring works, validation approach) is in [`docs/proposal/architecture-draft.pdf`](docs/proposal/architecture-draft.pdf).

## Repo structure

| Path | Owner | Purpose |
|---|---|---|
| [`ingestion/`](ingestion/) | Slava | Kafka producer — polls Gamma API |
| [`streaming/`](streaming/) | Slava | Kafka consumer — writes to Cassandra |
| [`spark-jobs/`](spark-jobs/) | Roshit | Batch job: feature engineering, K-means, anomaly scoring |
| [`dashboard/`](dashboard/) | Kevin | Reads `flagged_windows`, renders UI; owns end-to-end integration testing |
| [`sql/`](sql/) | Alvin | MySQL schema + Cassandra CQL (market metadata, flagged results, raw trades) |
| [`docs/course/`](docs/course/) | — | Course-provided project summary and grading rubrics (Phase 1 & 2) |
| [`docs/proposal/`](docs/proposal/) | — | Team's own draft architecture and build plan |
| [`docker-compose.yml`](docker-compose.yml) | — | Kafka + Cassandra + MySQL, the shared local dev stack |

Each code folder has its own README with ownership, scope, status, and a local verification step. Start there before writing code in that area.

## Getting started

Everyone develops inside their own VirtualBox VM (Docker already set up from the Docker & Python labs). The containers themselves are disposable — only code merges through GitHub.

```
git clone <repo-url> && cd project-641
cp .env.example .env          # defaults work fine for local dev
./scripts/preflight.sh
docker compose up -d          # use docker-compose if your VM has the legacy command
docker compose ps             # wait for all three services to report healthy
```

Verify each service is reachable:
```
docker exec -it polymarket-kafka kafka-topics.sh --list --bootstrap-server localhost:9092
docker exec -it polymarket-cassandra cqlsh -e "describe keyspaces"
docker exec -it polymarket-mysql mysql -u app -p polymarket -e "show tables;"
```

When done for the day: `docker compose down` (or the legacy `docker-compose down`). Data persists in named volumes; add `-v` only when you intentionally want to wipe it.

If you want to view the dashboard from your host machine's browser instead of inside the VM, set up VirtualBox port forwarding for the ports you need.

### Shared local connection contract

Copy `.env.example` and use its variable names in application code instead of repeating connection details. Clients running directly in the VM use `localhost:9092`, `localhost:9042`, and `localhost:3306`. A future service running inside this Compose project must use the service names instead: Kafka is `kafka:29092`, Cassandra is `cassandra:9042`, and MySQL is `mysql:3306`.

MySQL `.sql` files run only when its named volume is first initialized. Cassandra `.cql` files remain a manual step, as documented in [`sql/README.md`](sql/README.md). Do not delete volumes just to re-run a schema without coordinating with teammates; `docker compose down -v` removes all local stack data.

## Teammate handoff checklist

1. Read [`AGENTS.md`](AGENTS.md), this README, and the README in the folder you own.
2. Copy `.env.example` to `.env`, then run `./scripts/preflight.sh` before starting work.
3. Review §8 of the architecture draft. Do not silently settle an item still marked OPEN.
4. Create a branch named `<area>/<short-description>` and keep the PR within one owner area where possible.
5. Add dependencies and an exact run/test command to your component README as part of the same PR.
6. Before handoff, run `./scripts/preflight.sh --running` with the stack up and record any component-specific verification in the PR.

Current cross-component contracts are intentionally minimal. Schema owners should land table definitions before downstream owners hard-code columns; producers and consumers should agree on a versioned message example before implementing both sides independently.

## Git workflow

- `main` is protected — no direct pushes, PRs only
- Branch naming: `<area>/<short-description>` (e.g. `spark/feature-engineering`, `dashboard/flagged-table-view`)
- Open a PR against `main` once your piece works locally against the containers
- At least one other teammate reviews before merging
- Pull `main` and re-run `docker-compose up` before starting new work each session

## Current status

Phase 1 scaffold — folder structure, shared `docker-compose.yml`, environment contract, and reference docs are in place. No pipeline code or database schema has been written yet. Phase 1 target (due Oct 14): all three containers running, a minimal Kafka producer/consumer moving a test message into Cassandra, and a MySQL `markets` table with sample rows.

The Compose file has static configuration and health checks, but it still needs to be smoke-tested on a teammate VM with Docker; see the handoff checklist above. The proposal's category field, ingestion transport, and final K-means `k` remain open decisions.

## Docs

- [`docs/course/project-summary.docx`](docs/course/project-summary.docx) — assignment description
- [`docs/course/rubric-phase1.docx`](docs/course/rubric-phase1.docx), [`rubric-phase2.docx`](docs/course/rubric-phase2.docx) — grading rubrics
- [`docs/proposal/architecture-draft.pdf`](docs/proposal/architecture-draft.pdf) — team's architecture & methodology draft
- [`docs/proposal/build-plan.docx`](docs/proposal/build-plan.docx) — repo setup, per-role task breakdown, reading lists

See also [`AGENTS.md`](AGENTS.md) if you're an AI agent working in this repo.
