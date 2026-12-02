# Phase 2 contracts

> **Update 2026-11-29:** read the README's ["Update 2026-11-29"](README.md#update-2026-11-29-read-this-first) first. It overrides this file where they differ: new dates and preconditions, Hadoop/YARN is a stretch goal, and Spark local mode is the ML layer.

**Step 0:** the docs branch `17NovPhase2Reqs` must be on GitHub before any task starts. Task branches start from it and merge in `origin/main` (see the README, "Branches and PRs").

Every Phase 2 task builds against the names, paths, tables and limits below, so tasks can run in parallel and still fit together. **Don't change a contract in your PR.** If one is wrong or missing, raise it under "Contract questions" in your report and stop if you can't continue (see [`README.md`](README.md)). Only Roshit edits this file, on `17NovPhase2Reqs`; open task branches pick changes up by merging that branch again.

## 1. Containers and Compose layout

The root [`docker-compose.yml`](../../docker-compose.yml) stays the single entry point. The Hadoop services live in their own file, which the root file pulls in with `include:`, so the Hadoop PR doesn't collide with other PRs.

| Service | Owner (task) | Image | Profile | Kind | `container_name` |
|---|---|---|---|---|---|
| `kafka`, `cassandra`, `mysql` | existing | unchanged | default | store | unchanged |
| `kafka-init`, `cassandra-init` | existing | unchanged | default | one-shot | unchanged |
| `mysql-migrate` | Alvin (A1) | `mysql:8.0` | default | one-shot, runs on every `up` | `polymarket-mysql-migrate` |
| `puller`, `loader`, `consumer`, `dashboard` | existing | `polymarket-python:dev` | default | long-running | unchanged |
| `scorer` (pandas, kept as the reference) | existing | `polymarket-python:dev` | `jobs` | on demand | unchanged |
| `spark-scorer` | Roshit (R1) | `polymarket-spark:dev` | `jobs` | on demand (`docker compose run --rm spark-scorer`) | `polymarket-spark-scorer` |
| `scheduler` | Slava (S3) | `polymarket-spark:dev` | default | long-running | `polymarket-scheduler` |
| `namenode`, `datanode`, `resourcemanager`, `nodemanager`, `historyserver` | Alvin (A2) | `bde2020/hadoop-<service>:2.0.0-hadoop3.2.1-java8` | `hadoop` | long-running | `polymarket-<service>` |
| `hdfs-init` | Alvin (A2) | `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` | `hadoop` | one-shot | `polymarket-hdfs-init` |
| `hdfs-archiver` | Slava (S4) | `polymarket-python:dev` | `hadoop` | long-running | `polymarket-hdfs-archiver` |

- The default stack has 11 services: 3 stores, 3 one-shots and 5 long-running. With `--profile hadoop` it has 18. A Spark run on YARN adds its YARN containers (application master and executor) inside `nodemanager`.
- Every Hadoop service sets `hostname:` to its service name (for example `hostname: datanode`), so WebHDFS redirects and YARN node addresses resolve inside the Compose network.
- Files:
  - Hadoop: `docker/hadoop/compose.hadoop.yml`, `docker/hadoop/hadoop.env`, `docker/hadoop/conf/*.xml`
  - Spark: `docker/spark/Dockerfile`
  - The root file adds `include: [docker/hadoop/compose.hadoop.yml]` at the top level (A2).
- **Shared-file edits:** add your service block at the end of `services:` in the root file. If a merge conflicts in `docker-compose.yml` or `.env.example`, keep both sides, **except** never add a variable that's already present: a duplicate key in an `environment:` block makes `docker compose config` fail. Skip any variable another task already added.
- **Image builds:** `polymarket-spark:dev` is built from `docker/spark/Dockerfile` and runs like the Python services:
  - repo mounted at `/app`, `working_dir: /app`
  - `user: "${UID:-1000}:${GID:-1000}"`, `HOME=/tmp`
  - the same `MYSQL_*`, `CASSANDRA_*` and `KAFKA_*` environment as the `x-python` anchor

### Environment: how to add variables without losing the shared ones

YAML `<<:` merges are shallow. A service that uses `<<: *python` and adds its own `environment:` block **replaces** the anchor's whole environment, so it loses `MYSQL_HOST`, `CASSANDRA_HOST`, `KAFKA_BOOTSTRAP_SERVERS` and `DATA_DIR`. The `puller` service has this bug today: `docker compose config puller` shows only `PULLER_MARKETS`.

- **Python services** (`x-python`): add new variables as lines in the shared `x-python.environment` block, as `NAME: ${NAME:-default}`, and never give such a service its own `environment:` block. Every Python service then gets every variable, which is harmless. S2 moves `PULLER_MARKETS` into the shared block and deletes the puller's own `environment:`.
- **Spark services:** R1 defines a second anchor, `x-spark: &spark`. It holds the image, build, user, volumes, `mem_limit: 1500m` and a full `environment:` (everything in `x-python.environment` plus the Spark variables). `spark-scorer` and `scheduler` both use `<<: *spark` with no `environment:` of their own. S3 adds its scheduler variables to the `x-spark.environment` block.
- Check after any change: `docker compose config <service>` must still list `MYSQL_HOST`, `CASSANDRA_HOST` and `KAFKA_BOOTSTRAP_SERVERS`.

## 2. Environment variables

Add each variable to `.env.example` in the task that introduces it, with a one-line comment. Compose services get container-side values (service names, not `localhost`).

| Variable | Default (7 GB VM) | Demo VM | Introduced by | Read by |
|---|---|---|---|---|
| `SPARK_MASTER` | `local[2]` | `yarn` | R1 | `spark-jobs/submit.sh` |
| `SPARK_DRIVER_MEMORY` | `1g` | `1g` | R1 | `submit.sh` |
| `MODEL_DIR` | `file:///app/data/models` | `hdfs:///polymarket/models` | R1 | Spark job |
| `FEATURES_DIR` | `file:///app/data/features` | `hdfs:///polymarket/features` | R1 | Spark job |
| `HADOOP_CONF_DIR` | `/app/docker/hadoop/conf` (set in Compose for Spark services) | same | R1 | `spark-submit` |
| `HADOOP_USER_NAME` | `root` | `root` | R1 | `spark-submit`, HDFS clients |
| `COMPOSE_PROFILES` | *(unset)* | `hadoop` | A2 (documented) | Docker Compose |
| `WEBHDFS_URL` | `http://namenode:9870` | same | A2 (documented) | S4, K2 |
| `YARN_RM_URL` | `http://resourcemanager:8088` | same | A2 (documented) | K2 |
| `HDFS_USER` | `root` | `root` | S4 | `archive_hdfs.py` |
| `HDFS_ARCHIVE_INTERVAL_SECONDS` | `300` | `300` | S4 | `hdfs-archiver` |
| `SCORER_INTERVAL_MINUTES` | `15` | `15` | S3 | `scheduler` |
| `SCHEDULER_INITIAL_DELAY_SECONDS` | `120` | `180` | S3 | `scheduler` |
| `SCORER_HOURS` | `24` | `24` | S3 | `scheduler` (passed as `--hours`) |
| `SCORE_THRESHOLD` | `2.0` | `2.0` | S3 (2026-12-02) | `scheduler` (passed as `--threshold`) |
| `SCORE_MIN_TRADES` | `3` | `3` | S3 (2026-12-02) | `scheduler` (passed as `--min-trades`) |
| `MODEL_KEEP_RUNS` | `48` | `48` | S3 (2026-12-02) | `scheduler` (run directories kept under a `file://` `MODEL_DIR`/`FEATURES_DIR`) |
| `MODEL_RUNS_TABLE` | `model_runs` | same | K1 | dashboard `config.py` |
| `STORE_RETRY_MAX_SECONDS` | `60` | `60` | S1 | `streaming/consumer.py` |
| `KAFKA_CONSUMER_GROUP` | `polymarket-sink` (already read by the consumer) | same | S1 (documented) | consumer, K2 |
| `PULLER_MARKETS` | `10` (exists) | `10` | existing; S2 uses it as the active-market target | puller |

Always give `MODEL_DIR` and `FEATURES_DIR` a scheme (`file://` or `hdfs://`). Once `docker/hadoop/conf/core-site.xml` exists, a path without a scheme resolves to HDFS, even in local mode.

The Hadoop and dashboard URLs (`WEBHDFS_URL`, `YARN_RM_URL`) are container-side values. Put them in `.env.example` under a `# Container-side (Compose services)` comment, because the rest of that file is host-side.

On the demo VM, `.env` sets `SPARK_MASTER=yarn`, `COMPOSE_PROFILES=hadoop`, `MODEL_DIR=hdfs:///polymarket/models` and `FEATURES_DIR=hdfs:///polymarket/features`. Nothing else changes.

## 3. Ports

| Port | Service | Notes |
|---|---|---|
| 9092 / 29092 | Kafka | existing: external / internal listener |
| 9042 | Cassandra | existing |
| 3306 | MySQL | existing |
| 8501 | Dashboard | existing |
| 9870 | NameNode web UI and WebHDFS | `hadoop` profile |
| 9000 | HDFS RPC (`fs.defaultFS=hdfs://namenode:9000`) | `hadoop` profile |
| 9864 | DataNode (WebHDFS redirects here) | `hadoop` profile, not published |
| 8088 | ResourceManager web UI and REST | `hadoop` profile |
| 8042 | NodeManager | `hadoop` profile, not published |
| 8188 | Timeline/history server | `hadoop` profile |
| 4040 | Spark driver UI while a job runs | not published; reach it with `docker compose exec` |

## 4. HDFS layout

`hdfs-init` (A2) creates these with mode 777, after `hdfs dfsadmin -safemode wait`.

| Path | Written by | Contents |
|---|---|---|
| `/polymarket/raw/dt=YYYY-MM-DD/<file>.jsonl` | `hdfs-archiver` (S4) | Copies of puller files from `data/outbox/processed/`. The date is in UTC and taken from the file's mtime. The name stays unchanged. |
| `/polymarket/features/<run_id>/` | Spark job (R1/R2) | Parquet: one row per scored (market, window), with every feature, `cluster` and `anomaly_score` |
| `/polymarket/models/<run_id>/` | Spark job (R1/R2) | `KMeansModel.save()` output for the chosen k |
| `/spark-logs` | Spark (R2, optional) | Spark event logs |

In local mode the same layout sits under `file:///app/data/features/<run_id>/` and `file:///app/data/models/<run_id>/`, which is `data/features/` and `data/models/` in the repo. Both are gitignored because `data/` is.

## 5. MySQL: `model_runs` (new) and `flagged_windows` (unchanged)

A1 lands this DDL verbatim as `sql/03_model_runs.sql`. The other tasks can rely on it once A1 is on `main`.

```sql
USE polymarket;

-- One row per scoring run. Written by spark-jobs/, read by dashboard/.
CREATE TABLE IF NOT EXISTS model_runs (
  run_id          CHAR(36)      NOT NULL,   -- uuid4; also the directory name under MODEL_DIR / FEATURES_DIR
  started_at      DATETIME(3)   NOT NULL,   -- UTC
  finished_at     DATETIME(3)   NULL,       -- UTC; NULL while running
  status          VARCHAR(16)   NOT NULL,   -- running | succeeded | failed
  engine          VARCHAR(16)   NOT NULL,   -- spark-local | spark-yarn | pandas
  spark_app_id    VARCHAR(64)   NULL,       -- spark.sparkContext.applicationId, e.g. application_1732000000000_0001
  window_minutes  INT           NOT NULL,
  hours_scored    DOUBLE        NOT NULL,
  period_start    DATETIME(3)   NULL,       -- UTC, start of the scored period
  period_end      DATETIME(3)   NULL,       -- UTC, end of the scored period (exclusive)
  k               INT           NULL,       -- clusters in the final model
  k_source        VARCHAR(8)    NULL,       -- elbow | fixed
  elbow           JSON          NULL,       -- [{"k": 2, "cost": 1234.5}, ...] in k order
  cluster_shares  JSON          NULL,       -- [0.61, 0.22, ...]; index = cluster id
  threshold       DOUBLE        NOT NULL,
  markets_scored  INT           NULL,
  windows_scored  INT           NULL,
  windows_flagged INT           NULL,
  model_path      VARCHAR(255)  NULL,       -- e.g. hdfs:///polymarket/models/<run_id>
  features_path   VARCHAR(255)  NULL,       -- e.g. hdfs:///polymarket/features/<run_id>
  error           TEXT          NULL,       -- set when status = failed
  PRIMARY KEY (run_id),
  KEY idx_model_runs_started (started_at),
  CONSTRAINT chk_model_runs_status CHECK (status IN ('running', 'succeeded', 'failed')),
  CONSTRAINT chk_model_runs_engine CHECK (engine IN ('spark-local', 'spark-yarn', 'pandas'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
```

- **Lifecycle:** the Spark job inserts a `running` row first. It updates the same row to `succeeded` or `failed` at the end, setting `finished_at`, the counts and the paths, plus `error` on failure. The pandas scorer doesn't write `model_runs`; the `pandas` engine value is reserved. **Abandoned runs (2026-12-02):** a run killed mid-way (OOM, `docker kill`) leaves its row `running`. Every run goes through `submit.sh`'s lock, so the next run, before inserting its own row, sets any `running` row to `failed` with `error = 'abandoned: the process ended before the run finished'`.
- **`flagged_windows`:** no schema change. Each run replaces the flagged windows of the markets it scored **within its scored period `[start, end)`** (changed 2026-12-02: it used to delete every flag of those markets, so a scheduled 24 h run would have erased all older flags every 15 minutes). A window is flagged when `anomaly_score >= --threshold` **and** `trade_count >= --min-trades` (default 3; scoring is unchanged). The `features` JSON keeps today's keys (the 6 model features, `unique_wallets`, `price_volatility`, `abs_price_change`, `cluster`) and gains **`run_id`** when written by the Spark job.
- **Migrations:** `sql/*.sql` runs only when the MySQL volume is first created. `mysql-migrate` (A1) applies every `sql/03_*.sql` and later file on every `up`, so existing volumes get new tables. Every migration file must therefore be idempotent (`CREATE TABLE IF NOT EXISTS`, no bare `ALTER`).

## 6. The Spark job

**Image** (`docker/spark/Dockerfile`, R1):
- Based on `FROM apache/spark:3.5.0`, which is already pulled on Roshit's VM. It's Ubuntu 20.04 with **Python 3.8** and Java 11.
- `ENV PATH=/opt/spark/bin:$PATH`. The base image's PATH doesn't include `spark-submit`.
- **The user problem:** Compose runs the container as `${UID}:${GID}` (1000 by default), which has no account entry in the image. Hadoop's login on Java 11 then fails at SparkContext start (`LoginException … invalid null input: name`). The image's own `/opt/entrypoint.sh` works around this with libnss-wrapper, but our `entrypoint:` replaces it. So `submit.sh` must start with the same workaround: if `id -un` fails, write a passwd file to `/tmp` and export `LD_PRELOAD=/usr/lib/libnss_wrapper.so NSS_WRAPPER_PASSWD=… NSS_WRAPPER_GROUP=/etc/group`. Copy the `attempt_setup_fake_passwd_entry` function from `/opt/entrypoint.sh` in the image; the library is `/usr/lib/libnss_wrapper.so` (`docker run --rm --entrypoint cat apache/spark:3.5.0 /opt/entrypoint.sh`). **Fix (2026-11-28):** the image's version writes a literal `${SPARK_USER_NAME:-anonymous uid}` as the comment field, and its `:` shifts the passwd fields, so Java's `user.home` becomes `-anonymous uid}` and `spark-submit` fails with "basedir must be absolute". `submit.sh` writes a plain comment and `$HOME` as the home directory instead. `submit.sh` passes a lone `--version` straight to `spark-submit --version`, which is a quick check that the image works. The login fix itself is proven only by a run that starts a SparkContext (the R1 `--dry-run`).
- Python packages: `numpy==1.24.4`, `pandas==2.0.3`, `sqlalchemy>=2.0,<2.1`, `pymysql>=1.1,<1.2`, `cryptography>=42,<44`. These all publish Python 3.8 wheels.
- Jars baked into `/opt/spark/jars/`, so no `--packages` download at run time:
  - `https://repo1.maven.org/maven2/com/datastax/spark/spark-cassandra-connector-assembly_2.12/3.5.0/spark-cassandra-connector-assembly_2.12-3.5.0.jar`
  - `https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar`

**Code rules** (these are what make YARN work):
- **Python 3.8 syntax and stdlib only** in anything the Spark image imports:
  - use `timezone.utc`, never `datetime.UTC`
  - no `match`
  - no `X | Y` type unions
- **No Python UDFs, `pandas_udf`, or RDD `map`/`lambda` work.** The YARN NodeManager image (Debian, Java 8) has no Python, so executors can't run Python code. Use DataFrame built-ins (`pyspark.sql.functions`, window functions) and `pyspark.ml` only. Python runs on the driver, which lives in the Spark container.
- **Reading:**
  - Cassandra through the connector: `spark.read.format("org.apache.spark.sql.cassandra").options(keyspace=..., table="trades_by_market")`, with `spark.cassandra.connection.host=cassandra`
  - MySQL `markets` through JDBC: `jdbc:mysql://mysql:3306/polymarket`, driver `com.mysql.cj.jdbc.Driver`
- **Writing:** the job collects the flagged windows (a few hundred rows at most) to the driver with `toPandas()`. It writes them to MySQL with the shared `write_mysql` in `spark-jobs/common.py`, and writes `model_runs` with SQLAlchemy on the driver. Features and models go to `FEATURES_DIR` / `MODEL_DIR` through Spark.
- Set `spark.sql.session.timeZone=UTC`.

**CLI** (`spark-jobs/score_windows_spark.py`). Defaults match `score_windows_local.py`:

```
--hours 24  --window-minutes 15  --threshold 2.0  --min-trades 3  --min-cluster-share 0.05  --seed 641
--k N            fixed k (k_source = fixed); omit to choose k by the elbow (k_source = elbow)
--k-min 2  --k-max 8   elbow search range
--end YYYY-MM-DDTHH:MM  end of the scored period in UTC (default: now, floored to the window)
--dry-run        print results; write nothing to MySQL, MODEL_DIR or FEATURES_DIR
--dump-json PATH write the parity file (format below)
```

**`--dump-json` format** (both scorers write exactly this):

```
{"windows_scored": 768,
 "flagged":  [{"market_id": "123", "window_start": "2026-11-20T14:15:00Z", "anomaly_score": 3.412}, ...],   // sorted by score, descending
 "features": [{"market_id": "123", "window_start": "2026-11-20T14:15:00Z",
               "z_log_volume": 0.1, "z_log_trade_count": 0.2, "z_unique_wallets": 0.0,
               "z_price_volatility": 0.0, "z_abs_price_change": 0.0, "largest_trade_share": 0.0}, ...]}   // every scored window
```

- Feature values are the 6 `FEATURES`, **before** the global standardisation.
- `window_start` is UTC in `%Y-%m-%dT%H:%M:%SZ` format.
- Floats are unrounded.
- **Parity rule:** `windows_scored` must be equal and every feature within 1e-6. Those are hard requirements, because the features are deterministic. The top-20 overlap of flags (target ≥ 14) depends on k-means initialisation, which differs between Spark and the prototype. Report it, but a miss there isn't a failure.

- **Exit codes:** `0` means succeeded. `1` means failed, with the `model_runs` row set to `failed`. `2` means there was nothing to score: no trades, or no market with enough windows; nothing is written.
- **Logging:** set the Spark log level to WARN (`spark.sparkContext.setLogLevel("WARN")` plus `--conf spark.ui.showConsoleProgress=false`), so the job's own lines aren't buried.
- **Last stdout line on success:** `run <run_id> succeeded: engine=<engine> k=<k> windows=<n> flagged=<m>`.

**Elbow rule (deterministic):**
1. Fit `KMeans(k, seed=--seed, maxIter=100)` for every k in `[k-min, k-max]`.
2. Record `cost = model.summary.trainingCost`.
3. Scale both k and cost to 0..1.
4. Choose the k whose point is farthest from the straight line between the first and last points.
5. On ties, take the smaller k.

**Launcher** (`spark-jobs/submit.sh [job args...]`, R1). Every run goes through it: manual runs, `spark-scorer` and the scheduler.
- It runs `mkdir -p data/locks`, then takes a lock with `flock -n data/locks/scorer.lock`, a shared file on the bind mount. If another run holds the lock, it prints `skipped: another scoring run is in progress` and exits **75**.
- In `local[*]` mode it uses `--master "$SPARK_MASTER" --driver-memory "$SPARK_DRIVER_MEMORY"`.
- With `yarn` it adds:
  ```
  --deploy-mode client --num-executors 1 --executor-cores 1 --executor-memory 512m
  --conf spark.yarn.am.memory=512m --conf spark.driver.host=$(hostname -i)
  --conf spark.driver.bindAddress=0.0.0.0
  ```
- It always passes `--conf spark.sql.session.timeZone=UTC --conf spark.cassandra.connection.host=cassandra`.

## 7. Hadoop settings (A2)

Start from the class lab's `~/docker-hadoop/hadoop.env` (`CORE_CONF_fs_defaultFS=hdfs://namenode:9000` and the rest). It's sized for a 16 GB machine, so `docker/hadoop/hadoop.env` must override these values:

```
YARN_CONF_yarn_nodemanager_resource_memory___mb=2560
YARN_CONF_yarn_nodemanager_resource_cpu___vcores=2
YARN_CONF_yarn_scheduler_minimum___allocation___mb=256
YARN_CONF_yarn_scheduler_maximum___allocation___mb=2048
YARN_CONF_yarn_scheduler_capacity_root_default_maximum___allocation___mb=2048
YARN_CONF_yarn_scheduler_capacity_root_default_maximum___allocation___vcores=2
YARN_CONF_yarn_nodemanager_vmem___check___enabled=false
MAPRED_CONF_mapreduce_map_memory_mb=512
MAPRED_CONF_mapreduce_reduce_memory_mb=1024
MAPRED_CONF_mapred_child_java_opts=-Xmx400m
MAPRED_CONF_mapreduce_map_java_opts=-Xmx400m
MAPRED_CONF_mapreduce_reduce_java_opts=-Xmx800m
MAPRED_CONF_yarn_app_mapreduce_am_resource_mb=512
MAPRED_CONF_yarn_app_mapreduce_am_command___opts=-Xmx400m
```

- **Daemon heaps,** set per service as environment variables: `HDFS_NAMENODE_OPTS=-Xmx384m`, `HDFS_DATANODE_OPTS=-Xmx256m`, `YARN_RESOURCEMANAGER_OPTS=-Xmx384m`, `YARN_NODEMANAGER_OPTS=-Xmx384m`. The history server runs `yarn historyserver`, so give it `YARN_HISTORYSERVER_OPTS=-Xmx256m`, `YARN_TIMELINESERVER_OPTS=-Xmx256m` and `HADOOP_HEAPSIZE_MAX=256m`; whichever one that command reads then applies. Check the running heap with `docker compose exec historyserver sh -c "cat /proc/[0-9]*/cmdline | tr '\\0' ' '"`, because the image may have no `ps`.
- **NameNode:** set `CLUSTER_NAME=polymarket` in its `environment:`. The image's `run.sh` exits with "Cluster name not specified" without it. The lab sets it per service, not in `hadoop.env`.
- **Commands in these images:** the image entrypoint (`/entrypoint.sh`) first turns the `*_CONF_*` variables into XML, then ends with an unquoted `exec $@`. So `command: ["sh", "-c", "a && b"]` gets split into words and breaks. Overriding `entrypoint:` skips the XML step, and then `hdfs` falls back to `file:///`. Put multi-step commands in a script, `docker/hadoop/hdfs-init.sh`, mount it read-only, and use `command: ["/hdfs-init.sh"]` (a single word).
- **Health checks** use `curl -fs http://localhost:<port>/` on 9870, 9864, 8088, 8042 and 8188. `curl` is in the bde2020 images.
- **Client config for Spark,** in `docker/hadoop/conf/`, mounted read-only into the Spark services as `HADOOP_CONF_DIR`:
  - `core-site.xml`: `fs.defaultFS=hdfs://namenode:9000`
  - `yarn-site.xml`: `yarn.resourcemanager.hostname=resourcemanager`, `yarn.resourcemanager.address=resourcemanager:8032`
  - `hdfs-site.xml`: `dfs.client.use.datanode.hostname=true`

## 8. Memory budget

Caps are Compose `mem_limit`. The default stack must stay under about 6 GB of caps for the team's 7 GB VMs with no swap.

| Service | Cap | Stack |
|---|---|---|
| kafka / cassandra / mysql | 1g / 1400m / 700m (existing) | default |
| consumer / dashboard | 300m / 600m (existing) | default |
| puller / loader | add `mem_limit: 256m` each only if your task touches them | default |
| scheduler (runs the Spark driver) | 1500m | default |
| spark-scorer | 1500m, never run at the same time as a scheduled run (the lock enforces this) | `jobs` |
| namenode / datanode / resourcemanager / historyserver | 512m / 384m / 512m / 384m | `hadoop` |
| nodemanager (YARN containers live inside it) | 3g | `hadoop` |
| hdfs-archiver | 256m | `hadoop` |

- **Demo VM:** at least 10 GB of RAM, with 12 GB preferred.
- **YARN on a 7 GB VM (lean mode, for development only):** name the services explicitly instead of a bare `up`. A bare `docker compose --profile hadoop up -d` starts everything again.
  ```
  docker compose stop puller loader consumer dashboard kafka scheduler 2>/dev/null
  docker compose --profile hadoop up -d mysql cassandra namenode datanode resourcemanager nodemanager historyserver hdfs-init
  ```
  The Spark job needs only Cassandra, MySQL and Hadoop. When you're done, `docker compose --profile hadoop stop namenode datanode resourcemanager nodemanager historyserver` then `docker compose up -d`.

## 9. Branches, PR titles and preconditions

Create each branch with the recipe in the README ("Branches and PRs"): from `origin/17NovPhase2Reqs`, then merge `origin/main`. Every PR targets `main`. A task may start only when its precondition passes on `origin/main`. Check one with:

```
git fetch origin && test -n "$(git ls-tree --name-only origin/main <path>)" && echo READY || echo BLOCKED
```

| Task | Branch | PR title | Precondition paths on `origin/main` |
|---|---|---|---|
| S0 | `Phase2SlavaS0` | `ingestion: collect trades from Data API v2 (S0)` | — |
| A1 | `Phase2AlvinA1` | `sql: model_runs table and migrate job (A1)` | — |
| R1 | `Phase2RoshitR1` | `spark: PySpark MLlib K-means scorer and Spark image (R1)` | `sql/03_model_runs.sql` |
| A2 | `Phase2AlvinA2` | `infra: opt-in Hadoop profile, HDFS + YARN (A2)` | — |
| S1 | `Phase2SlavaS1` | `streaming: retry store connections instead of crash-looping (S1)` | — |
| S2 | `Phase2SlavaS2` | `ingestion: replace markets that stop trading (S2)` | — |
| K1 | `Phase2KevinK1` | `dashboard: Model page for scoring runs (K1)` | `sql/03_model_runs.sql` |
| K2 | `Phase2KevinK2` | `dashboard: HDFS, YARN, model-run and consumer-lag health (K2)` | `sql/03_model_runs.sql` |
| R2 | `Phase2RoshitR2` | `spark: run the scorer on YARN with HDFS output (R2)` | `spark-jobs/score_windows_spark.py`, `docker/hadoop/compose.hadoop.yml` |
| S3 | `Phase2SlavaS3` | `infra: scheduled Spark scoring (S3)` | `spark-jobs/submit.sh` |
| S4 | `Phase2SlavaS4` | `ingestion: archive processed puller files to HDFS (S4)` | `docker/hadoop/compose.hadoop.yml` |
| K3 | `Phase2KevinK3` | `dashboard: end-to-end check and demo runbook (K3)` | `spark-jobs/submit.sh`, `docker/hadoop/compose.hadoop.yml` |
| R3 | `Phase2RoshitR3` | `docs: final business requirements (R3)` | `spark-jobs/score_windows_spark.py` |
| A3 | `Phase2AlvinA3` | `docs: final architecture diagram (A3)` | `docker/hadoop/compose.hadoop.yml`, `spark-jobs/submit.sh`, `scripts/schedule_scorer.sh`, `ingestion/archive_hdfs.py` |
| S5 | `Phase2SlavaS5` | `docs: project debrief (S5)` | `Assignments/phase-02/deliverables/business-requirements-final.docx` |
| K4 | `Phase2KevinK4` | `docs: final presentation outline and demo script (K4)` | `docs/demo-runbook.md` |

Paperwork deliverables go in `Assignments/phase-02/deliverables/`.
