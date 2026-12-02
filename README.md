# Polymarket Market Surveillance Dashboard

CIS 641 Big Data Platform Project (Fall 2026). A platform that ingests live Polymarket trade data, flags statistically anomalous trading windows, and presents them on a dashboard for review.

**Framing:** this system flags *statistically unusual* trading activity — it does not and cannot prove market manipulation. There is no labeled ground-truth dataset to validate against, so this is a surveillance/review tool, not a fraud-detection tool. Keep that framing consistent in any docs, diagrams, or presentation material.

## Architecture

```
Polymarket public APIs: Gamma (markets), CLOB (order books), Data API v2 (trades)
        │  puller polls every 30 s (scripts/pull_polymarket.py)
        ▼
JSONL files in data/outbox/  (replayable; backfill writes here too)
        │  loader (ingestion/producer.py)
        ▼
Kafka, 3 topics × 3 partitions, keyed by market_id:
  polymarket-trades · polymarket-snapshots · polymarket-markets
        │  consumer group polymarket-sink (streaming/consumer.py)
        ├──────────────────────────────┐
        ▼                              ▼
Cassandra                         MySQL
  trades_by_market (raw trades)     markets (incl. rules_text, unstructured)
  snapshots_by_market               flagged_windows, model_runs
        │                              ▲
        ▼                              │
Spark MLlib K-means scorer (spark-jobs/score_windows_spark.py, via submit.sh)
  - 15-minute (market, window) features from Cassandra trades + MySQL markets
  - k chosen by the elbow rule; windows far from their cluster centre are flagged
  - default: Spark local mode in the spark-scorer container (docker compose run --rm spark-scorer)
  - opt-in: Spark on YARN with HDFS for features/models (`hadoop` profile, stretch goal)
  - scheduled runs: the `scheduler` service runs it every 15 min, one run at a time (S3); flagged = score ≥ 2.0 and ≥ 3 trades
        │
        ▼
Streamlit dashboard (dashboard/): flagged windows, market drill-down,
Model page (elbow, k, cluster shares), pipeline health for every stage
```

Full rationale for these choices (why Kafka despite low volume, why K-means over GMM, how anomaly scoring works, validation approach) is in [`docs/proposal/architecture-draft.pdf`](docs/proposal/architecture-draft.pdf). Running Spark on Hadoop was decided later (2026-10-09) and is recorded in [`Assignments/phase-01.md`](Assignments/phase-01.md).

**Collection starts with files.** [`scripts/pull_polymarket.py`](scripts/pull_polymarket.py) polls Polymarket every 30 s. It writes YES-outcome order-book snapshots (CLOB) and new trades (Data API) to completed JSONL files. The file loader, [`ingestion/producer.py`](ingestion/producer.py), publishes those files to Kafka: trades to `polymarket-trades`, snapshots to `polymarket-snapshots`, and the market registry to `polymarket-markets`. The design is in [`docs/polymarket-data-puller-spec.md`](docs/polymarket-data-puller-spec.md).

## Repo structure

| Path | Owner | Purpose |
|---|---|---|
| [`ingestion/`](ingestion/) | Slava | File loader: publishes the puller's files and market registry to Kafka |
| [`streaming/`](streaming/) | Slava | Kafka consumer: writes trades and snapshots to Cassandra, markets to MySQL |
| [`spark-jobs/`](spark-jobs/) | Roshit | Batch job: feature engineering, K-means, anomaly scoring |
| [`dashboard/`](dashboard/) | Kevin | Reads `flagged_windows`, renders UI; owns end-to-end integration testing |
| [`sql/`](sql/) | Alvin | MySQL schema + Cassandra CQL (market metadata, flagged results, raw trades) |
| [`scripts/`](scripts/) | — | `preflight.sh` stack checks; `pull_polymarket.py` data puller (Roshit) |
| [`Assignments/`](Assignments/) | — | Phase deliverable tracker, business requirements, architecture diagram (SVG) |
| [`docs/course/`](docs/course/) | — | Course-provided project summary and grading rubrics (Phase 1 & 2) |
| [`docs/proposal/`](docs/proposal/) | — | Team's own draft architecture and build plan |
| [`docker-compose.yml`](docker-compose.yml) | — | The whole pipeline: the three stores, init jobs, and the Python services |
| [`docker/python/`](docker/python/) | — | The one Python image every Python service runs on |

Each code folder has its own README with ownership, scope, status, and a local verification step. Start there before writing code in that area.

## Getting started

Everyone develops inside their own VirtualBox VM (Docker already set up from the Docker & Python labs). The containers themselves are disposable — only code merges through GitHub.

```
git clone <repo-url> && cd project-641
cp .env.example .env          # defaults work fine for local dev
./scripts/preflight.sh
docker compose up -d --build  # use docker-compose if your VM has the legacy command
./scripts/preflight.sh --running
```

`docker compose up -d --build` starts the whole pipeline:

| Service | What it does |
|---|---|
| `kafka`, `cassandra`, `mysql` | The stores. MySQL tables come from `sql/*.sql` on first start. |
| `kafka-init`, `cassandra-init` | One-shot jobs: create the Kafka topics and apply `sql/cassandra_schema.cql`, then exit 0 |
| `puller` | Polls Polymarket every 30 s into `data/outbox/ready/`. On first start it picks `PULLER_MARKETS` markets. |
| `loader` | `ingestion/producer.py`: publishes completed puller files to Kafka |
| `consumer` | `streaming/consumer.py`: Kafka → Cassandra (trades, snapshots) and MySQL (markets) |
| `dashboard` | Streamlit on http://localhost:8501 |
| `scorer` | Not started by `up`. Run the batch job with `docker compose run --rm scorer` |

The Python services share one image, [`docker/python/Dockerfile`](docker/python/Dockerfile), with the repo mounted at `/app`. Code edits only need `docker compose restart <service>`; rebuild with `--build` after changing a `requirements.txt`. The stack uses about 2 GB of RAM; Kafka and Cassandra heaps are capped at 512 MB.

Check each store directly:
```
docker exec polymarket-kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
docker exec polymarket-cassandra cqlsh -k polymarket -e "describe tables"
docker exec -it polymarket-mysql mysql -u app -p polymarket -e "show tables;"
```

When done for the day: `docker compose down` (or the legacy `docker-compose down`). Data persists in named volumes; add `-v` only when you intentionally want to wipe it.

If you want to view the dashboard from your host machine's browser instead of inside the VM, set up VirtualBox port forwarding for the ports you need.

### Data puller

The puller runs on a Mac or in the VM. It needs Python 3.11+ and outbound HTTPS, but not the containers. Create a fresh virtual environment in each place; don't copy one between machines.

```
python3 -m venv .venv && source .venv/bin/activate
python -m pip install -r requirements.txt
python scripts/pull_polymarket.py discover --limit 10 --outdir data
python scripts/pull_polymarket.py collect --interval 30 --cycles 3 --outdir data
```

Output goes to `data/`, which is gitignored:
- the market registry, in `data/metadata/markets.json`
- completed `snapshots_*.jsonl` and `trades_*.jsonl` files, in `data/outbox/ready/`
- the run log, in `data/logs/collector.log`

`--cycles 40` collects for about 20 minutes. Leave `--cycles` off to run until Ctrl+C. On a Mac, run long collections under `caffeinate -i` so the machine doesn't sleep partway through. `backfill --hours 24` fetches the last day of trades for the same markets.

### Local end-to-end demo (no Docker)

This runs puller files → local scorer → MySQL → dashboard on one machine, skipping Kafka and Cassandra. Use it when Docker isn't available. It needs a local MySQL. On a Mac, use `brew install mysql`; inside the VM, use the Compose `mysql` service.

```
mysql.server start
mysql -u root -e "CREATE DATABASE IF NOT EXISTS polymarket;
  CREATE USER IF NOT EXISTS 'app'@'localhost' IDENTIFIED BY 'apppass';
  CREATE USER IF NOT EXISTS 'app'@'127.0.0.1' IDENTIFIED BY 'apppass';
  GRANT ALL ON polymarket.* TO 'app'@'localhost'; GRANT ALL ON polymarket.* TO 'app'@'127.0.0.1';"
cat sql/01_markets.sql sql/02_flagged_windows.sql | mysql -u app -papppass -h 127.0.0.1 polymarket   # schema, once
python -m pip install -r requirements.txt -r dashboard/requirements.txt -r spark-jobs/requirements.txt
python scripts/pull_polymarket.py discover --limit 10 --outdir data
python scripts/pull_polymarket.py backfill --hours 24 --outdir data
python scripts/pull_polymarket.py collect --interval 30 --cycles 2 --outdir data
python spark-jobs/score_windows_local.py --source files --data data
streamlit run dashboard/app.py                                                  # http://localhost:8501
```

### Shared local connection contract

Copy `.env.example` and use its variable names in application code instead of repeating connection details. Clients running directly in the VM use `localhost:9092`, `localhost:9042`, and `localhost:3306`. Services running inside this Compose project use the service names instead: Kafka is `kafka:29092`, Cassandra is `cassandra:9042`, and MySQL is `mysql:3306`.

MySQL `.sql` files run only when its named volume is first initialized. The `cassandra-init` job applies `sql/cassandra_schema.cql` on every `up` (it is idempotent); see [`sql/README.md`](sql/README.md). Do not delete volumes just to re-run a schema without coordinating with teammates; `docker compose down -v` removes all local stack data.

## Teammate handoff checklist

1. Read [`AGENTS.md`](AGENTS.md), this README, [`STATUS.md`](STATUS.md), and the README in the folder you own.
2. Copy `.env.example` to `.env`, then run `./scripts/preflight.sh` before starting work.
3. Review §8 of the architecture draft. Do not silently settle an item still marked OPEN.
4. Create a branch named `<area>/<short-description>` and keep the PR within one owner area where possible.
5. Add dependencies and an exact run/test command to your component README as part of the same PR.
6. Before handoff, run `./scripts/preflight.sh --running` with the stack up and record any component-specific verification in the PR.

Current cross-component contracts are intentionally minimal. Schema owners should land table definitions before downstream owners hard-code columns; producers and consumers should agree on a versioned message example before implementing both sides independently.

## Workflow rules

These apply to everyone, teammates and AI agents alike.

1. **One branch per ticket item**, named `<area>/<short-description>` (e.g. `spark/feature-engineering`, `dashboard/flagged-table-view`). Branch from the latest `main`. Don't stack unrelated changes on one branch. **Phase 2 exception:** task branches are named `Phase2<Name><Task>` (e.g. `Phase2AlvinA1`) and start from `17NovPhase2Reqs`; see [`Assignments/phase-02/README.md`](Assignments/phase-02/README.md#branches-and-prs).
2. **Log in [`STATUS.md`](STATUS.md)** at each of these moments. Append a row to its Log table:
   - when you check out a new branch
   - when you open its PR
   - when it merges

   Record any design decision in its Decisions table at the same time.
3. **Roshit reviews every PR before it merges into `main`.** Don't merge your own PR; ask Roshit for review. Roshit's own PRs need an approval from any one teammate.
4. **No AI attribution** lines (e.g. "Co-Authored-By: …", "Generated with …") in commit messages or PR descriptions.

## Git workflow

- `main` is protected — no direct pushes, PRs only
- Open a PR against `main` once your piece works locally against the containers
- Pull `main` and re-run `docker compose up` before starting new work each session

## Current status

Phase 2 is due **Wed Dec 2, 2026, 6 pm CT**. The work order, contracts and per-teammate briefs and logs are in [`Assignments/phase-02/`](Assignments/phase-02/README.md); decisions and the change log are in [`STATUS.md`](STATUS.md).

**What runs** (default stack, fits a 7 GB VM: `docker compose up -d`):
- Live collection: the puller collects trades from Data API v2 again (v1 was retired on Nov 5), plus snapshots and market metadata. Files → Kafka → Cassandra and MySQL, with consumer lag at 0.
- ML layer: the PySpark MLlib K-means scorer, run on demand in Spark local mode with `docker compose run --rm spark-scorer`. Each run writes a `model_runs` row and its flagged windows. The pandas scorer stays as the parity reference.
- Dashboard at http://localhost:8501: flagged windows, market drill-down (raw trades from Cassandra, rules text), Model page, and a health page for every stage.
- End-to-end check: `docker compose run --rm --no-deps --entrypoint python dashboard scripts/e2e_check.py` traces one real trade through every stage (`--flagged` picks one from a flagged window).

**Profiles:**
- `jobs`: on-demand `scorer` (pandas) and `spark-scorer`.
- `hadoop` (opt-in, stretch goal): HDFS and YARN. The demo VM is ARM, and the Hadoop images are amd64-only, so the demo runs Spark in local mode and Hadoop is future work unless an Intel/AMD VM with ≥10 GB is available. Setup notes land in `docs/hadoop-setup.md` with A2.

**Demo:** [`docs/demo-runbook.md`](docs/demo-runbook.md) has the T-60 setup, the 3-minute live path and the fallbacks.

**Done for Phase 2 (Dec 2):** trades from Data API v2 (S0), consumer retries (S1), market rotation (S2), the `model_runs` table (A1), the Spark MLlib scorer (R1) and scheduled scoring (S3), the Model and health pages (K1, K2), the end-to-end check (K3) and the deliverables (BRD, diagram, deck, debrief in `Assignments/phase-02/deliverables/`). The default stack is 11 services and restarts itself after a reboot. **Future work:** the Hadoop profile (A2/R2/S4).

## Docs

- [`docs/course/project-summary.docx`](docs/course/project-summary.docx) — assignment description
- [`docs/course/rubric-phase1.docx`](docs/course/rubric-phase1.docx), [`rubric-phase2.docx`](docs/course/rubric-phase2.docx) — grading rubrics
- [`docs/proposal/architecture-draft.pdf`](docs/proposal/architecture-draft.pdf) — team's architecture & methodology draft
- [`docs/proposal/build-plan.docx`](docs/proposal/build-plan.docx) — repo setup, per-role task breakdown, reading lists
- [`docs/polymarket-data-puller-spec.md`](docs/polymarket-data-puller-spec.md) — data puller spec, with implementation notes
- [`Assignments/phase-01.md`](Assignments/phase-01.md) — Phase 1 deliverable tracker, open questions, decisions

See also [`AGENTS.md`](AGENTS.md) if you're an AI agent working in this repo.
