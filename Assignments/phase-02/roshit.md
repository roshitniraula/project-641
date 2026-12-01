# Roshit: ML layer (Spark MLlib) and the final BRD

> **Update 2026-11-29:** read the README's ["Update 2026-11-29"](README.md#update-2026-11-29-read-this-first) first. It overrides this file where they differ: new dates and preconditions, Hadoop/YARN is a stretch goal, and Spark local mode is the ML layer.

**Owner:** Roshit (`roshitniraula`). Area: `spark-jobs/`, `docker/spark/`, the BRD. Roshit also reviews and merges every teammate's PR; any one teammate approves Roshit's own (README "Reviews").
**Tasks:** R1 (wave 1), R2 (wave 2), R3 (wave 3).
**Report log:** [`reports/roshit.md`](reports/roshit.md).

## Read first, in this order

1. [`AGENTS.md`](../../AGENTS.md), [`README.md`](README.md) in this folder, [`CONTRACTS.md`](CONTRACTS.md): §1, §2, §5, §6 and §8 matter most here.
2. [`spark-jobs/README.md`](../../spark-jobs/README.md): the scoring design and why it is built this way.
3. [`spark-jobs/score_windows_local.py`](../../spark-jobs/score_windows_local.py): the pandas prototype you are porting. Every number the Spark job produces must match it, except where k-means initialisation differs.
4. [`sql/02_flagged_windows.sql`](../../sql/02_flagged_windows.sql), [`sql/cassandra_schema.cql`](../../sql/cassandra_schema.cql), and `sql/03_model_runs.sql` once A1 has merged.

## The problem

The course brief requires *"a machine learning component (Apache Spark – MLlib)"* (the Platform Complexity row, 20 points). Today the ML stage is `score_windows_local.py`, which is pandas and numpy. Your job is to make the platform's ML layer real Spark MLlib:
- The job reads raw trades from Cassandra and markets from MySQL.
- It builds 15-minute windows per market and computes the same per-market z-scored features.
- It picks k with the elbow method and clusters with `pyspark.ml.clustering.KMeans`.
- It scores every window by its distance to the nearest *large* cluster.
- It writes the flagged windows, a `model_runs` record, the model and the features.

The same code must run in Spark local mode on a 7 GB VM and on YARN under the Hadoop profile on the demo VM. Then you write the final 1-page business requirements document (the Business Requirements row, 20 points).

## Hard rules

- **You may edit:**
  - `spark-jobs/**`, `docker/spark/**`
  - your own service blocks in `docker-compose.yml` (`spark-scorer`; R2 may also change the Spark environment there)
  - your variables in `.env.example`
  - `Assignments/business-requirements.md`, `Assignments/phase-02/deliverables/business-requirements-final.*`
  - your report, and your rows in `STATUS.md`
- **Don't edit** `sql/`, `docker/hadoop/`, `dashboard/`, `ingestion/`, `streaming/`, `scripts/`, `docs/course/*` or `docs/proposal/*`.
- **Spark rules** (CONTRACTS §6):
  - Python 3.8 syntax
  - **no Python UDFs, `pandas_udf` or RDD lambdas**, because YARN executors have no Python
  - Cassandra through the connector, MySQL `markets` through JDBC
  - flagged rows written on the driver
- **Keep `score_windows_local.py` and the `scorer` service working.** They're the reference and the fallback.
- **Framing:** a flag is "statistically unusual, worth review", never manipulation. No precision or recall claims.
- No AI attribution. Never merge your own PR into `main` until a teammate has approved it (README "Reviews"). Branch and PR mechanics: README "Branches and PRs".

---

## R1 (wave 1): PySpark MLlib scorer and Spark image

**Branch:** `Phase2RoshitR1`. **PR title:** `spark: PySpark MLlib K-means scorer and Spark image (R1)`.
**Precondition:** `sql/03_model_runs.sql` is on `origin/main` (A1). If it isn't there yet, you may build and test with the DDL from CONTRACTS §5, applied by hand:
```
docker compose exec -T mysql sh -c 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" polymarket' < /tmp/model_runs.sql
```
Paste the DDL into `/tmp/model_runs.sql` first. Open the PR only after A1 is on `main`.

### Steps

1. **Shared code, `spark-jobs/common.py`.** Move `FEATURES`, `BROAD_TAGS`, `mysql_engine()`, `category()`, `parse_end_date()` and `write_mysql()` here from `score_windows_local.py`, written in Python 3.8 syntax (`from datetime import timezone`, `timezone.utc`).
   - Add an optional `run_id=None` parameter to `write_mysql`. When it's set, put `"run_id"` into each row's `features` JSON.
   - Change `score_windows_local.py` to import these, and replace its `datetime.UTC` with `timezone.utc`.
   - Add `--end` and `--dump-json` to the pandas scorer with the same meaning as in the Spark job (CONTRACTS §6), so the two can be compared.
   - Check the pandas scorer gives the same result as before your change. Run this before and after, with the same fixed `--end` so time doesn't move:
     ```
     docker compose run --rm --entrypoint python scorer spark-jobs/score_windows_local.py --source files --data data --end 2026-11-04T00:00 --hours 72 --dry-run
     ```
     Before your change `--end` doesn't exist yet, so run the "before" check on `main` with the same window by hand, or compare against the flag count after adding only `--end`.

2. **Image, `docker/spark/Dockerfile`.** Use exactly what CONTRACTS §6 lists: `FROM apache/spark:3.5.0`, `USER root`, `ENV PATH=/opt/spark/bin:$PATH`, the pip pins, and `curl -fL` of the 2 jars into `/opt/spark/jars/`. The image already has Python 3.8.10, `flock` and `/usr/lib/libnss_wrapper.so`.
   - Then return to a non-root default and set `WORKDIR /app`.
   - Tag it `polymarket-spark:dev` in Compose.

3. **Job, `spark-jobs/score_windows_spark.py`.** A port of `window_features`, `zscore_within_market` and `score`, using DataFrame operations only:
   - **Trades:** read from Cassandra `trades_by_market`. Keep rows with `valid = true` and `traded_at` in `[start, end)`. Cast `price` and `size` (Cassandra `decimal`) to double.
   - **Markets:** read `market_id, question` from MySQL `markets` over JDBC.
   - **YES price:** `yes_price = price` if `lower(outcome) == 'yes'`, else `1 - price`. `notional = price * size`.
   - **Window start:** `window(ts, "15 minutes").start`. It's aligned to the epoch, the same as pandas `floor`.
   - **Per-window aggregates:**
     - `trade_count`, `volume = sum(notional)`, `max_trade = max(notional)`, `unique_wallets = countDistinct(proxy_wallet)`
     - `price_volatility = stddev_samp(yes_price)`; null for one trade, then 0
     - first and last price by `(ts, record_id)` order, using `min_by`/`max_by` over `struct(ts, record_id)`
   - **Grid:** the full grid of markets × windows in `[start, end)`, built with `sequence` + `explode`, left-joined to the aggregates. Missing values become 0 as in pandas.
     - `abs_price_change = |last - first|`
     - `largest_trade_share = max_trade / volume` when `volume > 0`, else 0
   - **Activity filter:** keep markets with at least 8 windows that have trades (`MIN_ACTIVE_WINDOWS`), and log the skipped ones.
   - **Within-market z-scores** with `stddev_samp` over `Window.partitionBy("market_id")`, the same as pandas `std` (ddof 1). A std of 0 or null gives a z of 0. Volume and trade count are `log1p`-transformed before the z-score.
   - **Global standardisation** of the 6 FEATURES columns with `stddev_pop` (numpy `std`, ddof 0); use 1 where the std is 0. Then `VectorAssembler`.
   - **k:** if `--k` is set, use it (`k_source = fixed`). Otherwise use the elbow rule in CONTRACTS §6 (`k_source = elbow`).
   - **Score:**
     - Fit the final `KMeans(k, seed, maxIter=100)` and compute the cluster shares.
     - The "large" centroids are those with a share ≥ `--min-cluster-share`.
     - Distance = `least(...)` over large centroids of `sqrt(sum((col_i - c_i)^2))`, built as column expressions from `model.clusterCenters()`.
     - `anomaly_score = (dist - mean) / stddev_pop`; use 1 if 0.
   - **Flag** windows with `anomaly_score ≥ --threshold`.
   - **Writes** (skipped by `--dry-run`):
     - Insert the `model_runs` row at the start with `running`.
     - Save the model to `MODEL_DIR/<run_id>` and the features parquet to `FEATURES_DIR/<run_id>`.
     - Flagged rows: `toPandas()`, then `tz_localize("UTC")` the two timestamp columns, then `common.write_mysql(engine, None, {}, flagged, scored_ids, run_id=run_id)`.
     - Update `model_runs` to `succeeded` with counts, paths and `spark_app_id`. On any exception, update it to `failed` with `error` and exit 1.
   - **engine:** `spark-yarn` if the master starts with `yarn`, else `spark-local`.
   - **Exit codes, `--dump-json` format, logging and output:** as in CONTRACTS §6. On success, print the top 15 flagged windows like the pandas scorer does, and the contract's last line.

4. **Launcher, `spark-jobs/submit.sh`.** Exactly as in CONTRACTS §6: the passwd workaround first, then the lock, exit 75, local and YARN flags, `exec spark-submit … spark-jobs/score_windows_spark.py "$@"`. Make it executable. If the only argument is `--version`, `exec spark-submit --version` and stop. Otherwise `mkdir -p data/locks` and hold the lock for the whole run (`exec 9>data/locks/scorer.lock; flock -n 9 || { echo 'skipped: another scoring run is in progress'; exit 75; }`) so it's released when the process ends.

5. **Compose: an `x-spark: &spark` anchor plus the `spark-scorer` service.** Follow CONTRACTS §1 "Environment": all the variables live in the anchor, and the service has no `environment:` of its own. Settings:
   - `profiles: ["jobs"]`, `image: polymarket-spark:dev`, `build: docker/spark`
   - the Python services' environment, plus `SPARK_MASTER`, `SPARK_DRIVER_MEMORY`, `MODEL_DIR`, `FEATURES_DIR`, `HADOOP_CONF_DIR=/app/docker/hadoop/conf`, `HADOOP_USER_NAME`
   - `user: "${UID:-1000}:${GID:-1000}"`, `HOME=/tmp`, repo mounted at `/app`, `mem_limit: 1500m`
   - `entrypoint: ["spark-jobs/submit.sh"]`
   - `depends_on` `cassandra-init` (completed), `mysql-migrate` (completed) and `mysql` (healthy). If you build before A1 is merged, leave `mysql-migrate` out, because Compose rejects a dependency on a service that doesn't exist. Add it when you merge `origin/main` after A1 lands.

   Add `SPARK_MASTER`, `SPARK_DRIVER_MEMORY`, `MODEL_DIR`, `FEATURES_DIR`, `HADOOP_CONF_DIR` and `HADOOP_USER_NAME` to `.env.example`, with the CONTRACTS §2 defaults (`file:///app/data/...` for the two paths). `docker/hadoop/conf` may not exist yet; local mode doesn't need it.

6. **Parity check, `spark-jobs/parity_check.py A.json B.json`.** It prints `windows_scored` for both, the maximum absolute feature difference (matched on `market_id, window_start`), and the overlap of the top 20 flagged windows. Exit 0 when the windows are equal and every feature difference is < 1e-6. Print the overlap as information only (CONTRACTS §6 parity rule). Use only the standard library, so it runs in either image.

7. **Docs.** Update `spark-jobs/README.md`: status, how to run, the elbow rule, Python 3.8 and no-UDF rules, and the parity result.

### Acceptance (paste each result into your report)

**Which data to score:** Polymarket retired its trades API on Nov 5 (S0 fixes that), so Cassandra's trades end on 2026-11-05. Until S0 is merged and fresh trades have flowed for a day, score the historical window with `--end 2026-11-04T00:00 --hours 72`. If a run exits 2 (nothing to score), check the window with `docker compose exec cassandra cqlsh -k polymarket -e "SELECT market_id, traded_at FROM trades_by_market LIMIT 5"`, and move `--end` to a period that has trades.

```
W="--end 2026-11-04T00:00 --hours 72"     # the historical window; use "" once fresh trades exist
```

```
docker compose build spark-scorer                                            # builds polymarket-spark:dev
docker compose run --rm --entrypoint python3 spark-scorer -c "import sys,numpy,pandas;print(sys.version_info[:2])"   # (3, 8)
docker compose run --rm spark-scorer --version 2>&1 | grep -m1 -i "version 3.5"   # spark-submit is on PATH (the login fix is proven by the next line)
docker compose run --rm spark-scorer $W --dry-run                            # exits 0; prints the elbow costs, chosen k, flagged windows
docker compose run --rm spark-scorer $W                                      # last line: run <uuid> succeeded: engine=spark-local k=<k> ...
docker compose exec mysql sh -c 'mysql -uapp -p"$MYSQL_PASSWORD" polymarket -e "SELECT run_id,status,engine,k,k_source,windows_scored,windows_flagged FROM model_runs ORDER BY started_at DESC LIMIT 1"'   # succeeded, spark-local
docker compose exec mysql sh -c 'mysql -uapp -p"$MYSQL_PASSWORD" polymarket -e "SELECT COUNT(*) FROM flagged_windows WHERE JSON_EXTRACT(features, \"$.run_id\") IS NOT NULL"'   # equals windows_flagged
ls data/models/ data/features/                                               # a directory named <run_id> in each
# Parity: same --end for both
END=2026-11-04T00:00                                                         # or the current hour once fresh trades exist
docker compose run --rm spark-scorer --dry-run --k 4 --end $END --hours 72 --dump-json data/parity_spark.json
docker compose run --rm scorer --dry-run --k 4 --end $END --hours 72 --dump-json data/parity_pandas.json
docker compose run --rm --entrypoint python scorer spark-jobs/parity_check.py data/parity_spark.json data/parity_pandas.json   # exit 0; paste the overlap figure too
mkdir -p data/locks; ( flock data/locks/scorer.lock sleep 20 & ) ; sleep 1; docker compose run --rm spark-scorer --dry-run; echo "exit=$?"   # skipped ... exit=75
docker compose up -d && docker compose ps                                    # default stack still healthy; no new long-running services
```

**Done when** every command above gives the expected result and the PR is open. Add `Human check: open the dashboard's Flagged windows page and confirm the Spark run's flags appear`.

---

## R2 (wave 2): Run the scorer on YARN with HDFS output

**Branch:** `Phase2RoshitR2`. **PR title:** `spark: run the scorer on YARN with HDFS output (R2)`.
**Precondition:** `spark-jobs/score_windows_spark.py` and `docker/hadoop/compose.hadoop.yml` are both on `origin/main`.
- **Machine:** the demo VM (`free -g` total ≥ 10), or a 7 GB VM in lean mode (CONTRACTS §8).
- If neither is available, write a `blocked` entry naming the missing machine and stop.

> **Heads-up (README "Known risks"):** the demo VM isn't named yet, and R2 needs it (or lean mode). Naming it is your open item, due Nov 21.

### Steps

1. In `.env`, which isn't committed, set `COMPOSE_PROFILES=hadoop`, `SPARK_MASTER=yarn`, `MODEL_DIR=hdfs:///polymarket/models` and `FEATURES_DIR=hdfs:///polymarket/features`. Run `docker compose up -d`.
2. Make `submit.sh` work against YARN:
   - `HADOOP_CONF_DIR` points at `docker/hadoop/conf`, and the driver host is the container IP.
   - Spark uploads `/opt/spark/jars` to HDFS on each run. If a submit takes more than 90 s before the app is ACCEPTED, build the archive once by hand and document the commands in `spark-jobs/README.md`. The Spark image has no `hdfs` CLI, so build the zip in the Spark container (`cd /opt/spark/jars && zip -q -r /app/data/spark-jars.zip .`, using Python's `zipfile` if `zip` is missing), then upload it from the namenode container (`docker compose cp data/spark-jars.zip namenode:/tmp/ && docker compose exec namenode hdfs dfs -put -f /tmp/spark-jars.zip /spark/jars/`). Then add `--conf spark.yarn.archive=hdfs:///spark/jars/spark-jars.zip` to the YARN branch of `submit.sh`.
   - Optional: `spark.eventLog.enabled=true` with `spark.eventLog.dir=hdfs:///spark-logs`.
3. Confirm the executors reach `cassandra:9042` and `mysql:3306`; they share the Compose network. Confirm `model_runs.engine` is `spark-yarn` and `spark_app_id` starts with `application_`.
4. Document the YARN run in `spark-jobs/README.md`: the `.env` lines, the expected timings, and how to read the logs with `yarn logs -applicationId <id>` from the `resourcemanager` container.

### Acceptance

```
docker compose --profile hadoop ps                                                   # namenode, datanode, resourcemanager, nodemanager, historyserver healthy
docker compose run --rm spark-scorer $W                                              # last line: run <uuid> succeeded: engine=spark-yarn ...  ($W as in R1 until fresh trades exist)
curl -s "http://localhost:8088/ws/v1/cluster/apps?applicationTypes=SPARK&limit=1" | python3 -m json.tool | grep -E '"(state|finalStatus)"'   # FINISHED / SUCCEEDED
docker compose exec namenode hdfs dfs -ls /polymarket/models /polymarket/features   # a <run_id> directory in each
docker compose exec mysql sh -c 'mysql -uapp -p"$MYSQL_PASSWORD" polymarket -e "SELECT engine,spark_app_id,status FROM model_runs ORDER BY started_at DESC LIMIT 1"'   # spark-yarn, application_..., succeeded
docker stats --no-stream --format "{{.Name}} {{.MemUsage}}"                          # paste it; no container at its cap
```

**Done when** a YARN run succeeds end to end on the demo VM, and a local run still works with `SPARK_MASTER='local[2]' MODEL_DIR=file:///app/data/models FEATURES_DIR=file:///app/data/features docker compose run --rm spark-scorer`.

---

## R3 (wave 3): Final business requirements (1 page, Word)

**Branch:** `Phase2RoshitR3`. **PR title:** `docs: final business requirements (R3)`.
**Precondition:** `spark-jobs/score_windows_spark.py` is on `origin/main`.

> **Heads-up (README "Known risks"):** the Phase 1 BRD is ~1,150 words with 3 tables, against a ~550-word, one-page target. Plan the cuts before writing; S5 waits on your .docx. The BRD promises CRO/CFO KPIs that no dashboard view shows yet; say where they come from.

### Steps

1. Update [`Assignments/business-requirements.md`](../business-requirements.md) from Phase 1 to final:
   - **R5:** "Score windows with Spark MLlib K-means on YARN; k chosen by the elbow method each run; every run recorded in `model_runs`." Give it a "Done when" check.
   - **Add:**
     - scheduled scoring every 15 min (S3)
     - the HDFS archive of raw files, features and models (S4, R2)
     - the dashboard model and health views (K1, K2)
     - resilience: the consumer survives store restarts, and the puller replaces markets that stop trading (S1, S2)
   - **Stakeholders:** keep the upstream and downstream table, and add where each one interacts in the running system (the dashboard page, the `.env` threshold, the HDFS archive).
   - Keep the framing and the ROI table. State which numbers are assumptions.
2. Record the k decision. The architecture draft §8 leaves "final k" OPEN; settle it as "chosen per run by the elbow rule; typical k on our data = <value from model_runs>". Add it to the `STATUS.md` Decisions table.
3. Export to `Assignments/phase-02/deliverables/business-requirements-final.docx`. Neither pandoc nor LibreOffice is installed on Roshit's VM. Generate the .docx with python-docx in a container instead of a venv (the host's Python 3.14 has no `venv`/`ensurepip`): `docker compose run --rm --no-deps --entrypoint sh puller -c "pip install --user -q python-docx && python <your-script>.py"` (HOME is `/tmp` there, so `--user` works). Use pandoc instead if your machine has it. It must fit **one page** in Word at 11 pt with normal margins; trim it until it does. Check the page count with `libreoffice --headless --convert-to pdf` if LibreOffice is available. Otherwise keep it to about 550 words plus one table, and add a `Human check:` line to your report asking Roshit to open it in Word and confirm one page.

**Done when** the .docx is one page, its content matches the .md, and the PR is open.
