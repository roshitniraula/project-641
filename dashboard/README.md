# Dashboard (Person 4)

Streamlit front end for the Polymarket anomaly pipeline. It reads Spark's
`flagged_windows` results (joined to `markets`) from MySQL. It can also look up
raw trades in Cassandra and check Kafka, which is how we do the end-to-end trace.

| Page | What it's for | Build-plan task |
|---|---|---|
| **Flagged windows** | KPI row, table sorted by anomaly score, timeline, most-flagged markets, CSV export | 2, 3 |
| **Market drill-down** | Market metadata + rules text, score history, *why* a window was unusual (feature percentiles), raw-trade trace from Cassandra, review form | 4, 5 |
| **Validation** | Spot-check precision from your reviews, "did we catch a known news event?" check, Markdown export for the write-up | 5 |
| **Pipeline health** | Kafka / Cassandra / MySQL status, table row counts, and which real column the dashboard mapped to each field | 4 |

```
dashboard/
├── app.py                 # entrypoint + page registration
├── config.py              # all settings from env vars
├── db.py                  # MySQL: schema discovery, queries, reviews table
├── sources.py             # Kafka + Cassandra probes / trace (optional)
├── state.py               # Streamlit caching + friendly error screens
├── filters.py, charts.py  # sidebar filters, Plotly figures
├── views/                 # one file per page
├── scripts/seed_dev_data.py
├── tests/test_db.py
├── Dockerfile, compose.dashboard.yml, requirements.txt
└── .streamlit/config.toml
```

---

## Run it on the VM (Docker, recommended)

From the **repo root**, with the team stack defined in `docker-compose.yml`:

```bash
git checkout dashboard            # or dashboard/flagged-table-view (team naming rule)
cp -n .env.example .env

# Start the team stack plus the dashboard (the second -f adds just our service)
docker compose -f docker-compose.yml -f dashboard/compose.dashboard.yml up -d --build

docker compose ps                 # polymarket-dashboard should be Up (healthy)
```

Open **http://localhost:8501** in the VM's browser.

**Viewing it from your laptop's browser instead:** VirtualBox → your VM → Settings → Network →
Adapter 1 (NAT) → Advanced → Port Forwarding → add `Host Port 8501 → Guest Port 8501`.
Then open http://localhost:8501 on the host.

**No real results yet?** Seed sample data. Only rows whose id starts with `dev-` are touched, and it's safe to re-run:

```bash
docker compose -f docker-compose.yml -f dashboard/compose.dashboard.yml \
  exec dashboard python scripts/seed_dev_data.py
# later:  ... exec dashboard python scripts/seed_dev_data.py --remove
```

The code folder is bind-mounted into the container, so when you edit a `.py` file on the VM
the browser reloads on its own. You only need to rebuild (`--build`) when
`requirements.txt` changes.

Logs: `docker logs -f polymarket-dashboard`

## Run it without Docker (fast iteration)

```bash
cd dashboard
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export MYSQL_HOST=localhost CASSANDRA_HOST=localhost KAFKA_BOOTSTRAP=localhost:9092
python scripts/seed_dev_data.py      # optional sample data
streamlit run app.py
```

Tests (SQLite in memory, no containers needed): `python -m pytest -q`

---

## Settings (env vars)

| Variable | Default | Notes |
|---|---|---|
| `MYSQL_HOST` / `MYSQL_PORT` | `mysql` / `3306` | use `localhost` outside Docker |
| `MYSQL_USER` / `MYSQL_PASSWORD` / `MYSQL_DATABASE` | `app` / `apppass` / `polymarket` | same `.env` as the team compose file |
| `DATABASE_URL` | – | full SQLAlchemy URL override (e.g. `sqlite:///dev.db`) |
| `FLAGGED_TABLE` / `MARKETS_TABLE` | `flagged_windows` / `markets` | if Person 2 names them differently |
| `REVIEWS_TABLE` | `dashboard_reviews` | created automatically by the dashboard |
| `CASSANDRA_HOST` / `CASSANDRA_KEYSPACE` / `CASSANDRA_TABLE` | `cassandra` / `polymarket` / `trades_by_market` | for the trace |
| `KAFKA_BOOTSTRAP` / `KAFKA_TOPIC` | `kafka:29092` / `polymarket-trades` | the team names `KAFKA_BOOTSTRAP_SERVERS` / `KAFKA_TOPIC_TRADES` (`.env.example`, `docker-compose.yml`) also work |
| `DASH_CACHE_TTL` | `30` | seconds before queries re-run |

---

## Data contract: agree on this with Person 2 and Person 3

The dashboard **discovers** column names, so it can cope with naming differences
(`score`, `distance`, `start_time` … all work; see the alias lists at the top of
`db.py`). The **Pipeline health** page shows exactly what it mapped. These are the
names we're proposing, and the ones the seed script creates:

**`flagged_windows`** (written by Spark)

| column | type | required |
|---|---|---|
| `id` | INT AUTO_INCREMENT PK | recommended (stable key for reviews) |
| `market_id` | VARCHAR | **yes** (must match `markets.market_id`) |
| `window_start`, `window_end` | DATETIME, **UTC** | `window_start` **yes** |
| `anomaly_score` | DOUBLE | **yes** (distance to nearest centroid) |
| `cluster_id` | INT | optional |
| `trade_count`, `volume`, `price_volatility`, `largest_trade_share`, `unique_wallets`, `volume_z` | numeric | optional; plain columns *or* a JSON `features` column both work |
| `flagged_at` | DATETIME, UTC | optional (drives "most recent flag") |

**`markets`** (Person 2): `market_id` PK, `question`, `category`, `end_date`,
`current_odds` (0–1), `description` (the unstructured rules text), `slug` (enables the
"View on Polymarket" link).

**Cassandra trace** expects `PRIMARY KEY ((market_id), <timestamp>)`, the
model in the build plan. The dashboard reads the partition and clustering
columns from the table metadata, so their exact names don't matter.

Two requests that save a lot of debugging:
1. **Store times as UTC** in naive `DATETIME` columns (Spark: `spark.sql.session.timeZone=UTC`).
2. **Keep `market_id` identical** across Kafka messages, Cassandra, and both MySQL tables.

---

## Kafka: two problems the whole team will hit

**1. `bitnami/kafka:3.7` no longer pulls.** Bitnami moved its versioned images to
`bitnamilegacy/` in late August 2025, so the build plan's image now fails with
"not found". The smallest fix is changing one line in `docker-compose.yml` (same
env vars and volume path):

```yaml
    image: bitnamilegacy/kafka:3.7
```

Those images no longer receive updates. That's fine for a class project, but
`apache/kafka` is the long-term option (it needs different env vars).

**2. Other containers can't use `localhost:9092`.** The plan advertises
`PLAINTEXT://localhost:9092`, which works for scripts run on the VM but breaks any
*container* (dashboard, a containerised consumer, Spark) that connects to Kafka.
Inside a container, `localhost` is that container itself. Add an internal listener:

```yaml
    environment:
      - KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,INTERNAL://:29092
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092,INTERNAL://kafka:29092
      - KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,INTERNAL:PLAINTEXT
      - KAFKA_CFG_INTER_BROKER_LISTENER_NAME=INTERNAL
      # (keep NODE_ID, PROCESS_ROLES, CONTROLLER_* lines as they are)
```

Scripts on the VM keep using `localhost:9092`, and containers use `kafka:29092`.
Until this is merged, the Kafka row on **Pipeline health** will show red with a
metadata error. MySQL, and so the whole dashboard, works either way.

---

## End-to-end test checklist (task 4)

1. `docker compose ps`: all four containers Up.
2. **Pipeline health**: Kafka, Cassandra and MySQL all 🟢.
3. Person 1 publishes a test message → it appears in `kafka-console-consumer.sh`.
4. The consumer writes it to Cassandra → `cqlsh -e "SELECT * FROM polymarket.trades LIMIT 5"`.
5. Person 3 runs the Spark job → **Flagged windows** shows the new row (click *Refresh data*).
6. Open it in **Market drill-down** → *Fetch raw trades from Cassandra* → the same
   trades come back, and "Spark counted N … Cassandra returned N ✔ they match".
7. Screenshot the health page and the matched trace for the Phase 1 demo.

## Merging

The dashboard lives in its own compose file so this branch doesn't change the shared
`docker-compose.yml`. When the PR is approved, paste the `dashboard:` service from
`compose.dashboard.yml` into `docker-compose.yml` and delete the extra file.

## Custom React UI (not wired in)

`dist/index.html` and `package.json` hold an earlier single-page React monitor. `app.py`
doesn't load it. Its data contract predates `sql/`: it expects `trade_count`, `volume`,
`z_score_volume` and `rules_text` columns. Update that before adding it back as a page.
