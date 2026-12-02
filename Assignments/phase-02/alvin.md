# Alvin: storage layer, Hadoop profile and the final diagram

> **Update 2026-11-29:** read the README's ["Update 2026-11-29"](README.md#update-2026-11-29-read-this-first) first. It overrides this file where they differ: new dates and preconditions, Hadoop/YARN is a stretch goal, and Spark local mode is the ML layer.

**Owner:** Alvin (GitHub `Herve321`). Area: `sql/`, `docker/hadoop/`, the architecture diagram.
**Tasks:** A1 (wave 0, do it first, since 3 tasks wait on it), A2 (wave 1), A3 (wave 3).
**Report log:** [`reports/alvin.md`](reports/alvin.md).

## Read first, in this order

1. [`AGENTS.md`](../../AGENTS.md), [`README.md`](README.md) in this folder, [`CONTRACTS.md`](CONTRACTS.md): §1, §2, §3, §4, §5, §7 and §8 matter most here.
2. [`sql/README.md`](../../sql/README.md) and the 3 files in `sql/`.
3. The root [`docker-compose.yml`](../../docker-compose.yml): follow the patterns of the `kafka-init` and `cassandra-init` one-shot jobs and of the health checks.
4. The class Hadoop lab, which is on Roshit's VM at `~/docker-hadoop/` and on GitHub as `big-data-europe/docker-hadoop`: its `docker-compose.yml` and `hadoop.env`. The `bde2020/hadoop-*:2.0.0-hadoop3.2.1-java8` images are already pulled on Roshit's VM. On yours, `docker compose pull` fetches them, about 1.4 GB each and sharing layers.
5. For A3: [`Assignments/architecture-phase-01-v2.drawio`](../architecture-phase-01-v2.drawio) and its `.svg`.

## The problem

Two of the team's Phase 2 tasks depend on your storage work.

First, every Spark scoring run must leave a record: which k the elbow method chose, the cost curve, the cluster sizes, how many windows were flagged, and where the model was saved. That's the new MySQL table `model_runs`. The ML job writes it and the dashboard reads it. It has to reach teammates' **existing** MySQL volumes, which don't re-run `sql/*.sql`.

Second, the professor asked for Hadoop, and the team decided that Spark runs on YARN with HDFS as storage. You build that as an **opt-in** Compose profile, so the default stack still fits a 7 GB VM:
- NameNode, DataNode, ResourceManager, NodeManager and history server
- sized for a small VM
- with HDFS directories ready for the raw-file archive, features and models

Last, you produce the final architecture diagram (the Architecture Design row, 20 points; the Stakeholder Support row also reads it).

## Hard rules

- **You may edit:**
  - `sql/**`, `docker/hadoop/**`, `docs/hadoop-setup.md`
  - your own blocks in the root `docker-compose.yml`: the `mysql-migrate` service, and the top-level `include:`
  - your variables in `.env.example`
  - the diagram files in `Assignments/` and `Assignments/phase-02/deliverables/`
  - your report, and your rows in `STATUS.md`
- **Don't edit** other services' blocks, `spark-jobs/`, `dashboard/`, `ingestion/`, `streaming/`, `scripts/`, `docs/course/*` or `docs/proposal/*`.
- **The default `docker compose up -d` must not start any Hadoop container,** and its memory caps must not grow beyond what CONTRACTS §8 lists.
- **Never delete or recreate a volume** (`down -v`) to test a migration. The point of A1 is that existing data survives.
- No AI attribution. Never merge into `main`; Roshit reviews. Branch and PR mechanics: README "Branches and PRs".

---

## A1 (wave 0): `model_runs` table and migrate job

**Branch:** `Phase2AlvinA1`. **PR title:** `sql: model_runs table and migrate job (A1)`.
**Precondition:** none. Create the branch with the README recipe.

### Steps

1. Create `sql/03_model_runs.sql` with the DDL from CONTRACTS §5, **copied verbatim**, starting at `USE polymarket;`.
2. Add a one-shot `mysql-migrate` service to the root `docker-compose.yml`, at the end of `services:`:
   - `image: mysql:8.0`, `container_name: polymarket-mysql-migrate`, `restart: "no"`
   - `depends_on: mysql: condition: service_healthy`
   - the `./sql:/sql:ro` volume
   - the `MYSQL_ROOT_PASSWORD` environment variable, with the same default as the `mysql` service
   - `environment:` `MYSQL_PWD: ${MYSQL_ROOT_PASSWORD:-rootpass}`, so the client doesn't print the "password on the command line" warning
   - a `/bin/sh -c` command (Compose escaping with `$$`, as in `kafka-init`) that:
     1. waits until MySQL accepts TCP connections: up to 30 tries of `mysql -h mysql -uroot -e 'SELECT 1'`, 2 s apart. On a brand-new volume the health check can pass before the TCP server is up.
     2. applies every file matching `/sql/0[3-9]_*.sql` and `/sql/[1-9][0-9]_*.sql` in sorted order with `mysql -h mysql -uroot`, skipping patterns that match nothing (`[ -e "$$f" ] || continue`), and stopping at the first failure (`|| exit 1`)
     3. prints `applied <file>` for each file
   - It must exit 0 when there's nothing new, because the DDL is idempotent.
3. Update `sql/README.md`:
   - a row for `03_model_runs.sql` in the Files table
   - a "Migrations" paragraph: new tables go in a numbered, idempotent file, and `mysql-migrate` applies `03+` on every `up`
   - a `model_runs` entry under Tables

### Acceptance (on your existing stack, without wiping volumes)

Before your change, with the stack up on `main`, record the baseline: `docker compose exec mysql sh -c 'mysql -uapp -p"$MYSQL_PASSWORD" polymarket -e "SELECT COUNT(*) FROM flagged_windows"'`.

```
docker compose up -d
docker compose ps -a mysql-migrate                                         # Exited (0)
docker compose logs mysql-migrate | tail -5                                # no errors
docker compose exec mysql sh -c 'mysql -uapp -p"$MYSQL_PASSWORD" polymarket -e "SHOW TABLES"'          # markets, flagged_windows, model_runs (plus any existing tables)
docker compose exec mysql sh -c 'mysql -uapp -p"$MYSQL_PASSWORD" polymarket -e "SELECT COUNT(*) FROM flagged_windows"'   # same count as before your change
docker compose up mysql-migrate; echo "exit=$?"                             # runs in the foreground again: "applied …", exit=0, so it's idempotent
docker compose exec mysql sh -c 'mysql -uapp -p"$MYSQL_PASSWORD" polymarket -e "INSERT INTO model_runs (run_id,started_at,status,engine,window_minutes,hours_scored,threshold) VALUES (\"00000000-0000-0000-0000-000000000000\",NOW(3),\"bogus\",\"spark-local\",15,24,2); "'   # fails: CHECK constraint chk_model_runs_status
```

**Done when** all of the above match, and the PR is open. Add `Human check: tell Roshit, Kevin and Slava in the team chat that A1 is up for review (R1, K1 and K2 wait on it)`.

---

## A2 (wave 1): Opt-in Hadoop profile (HDFS + YARN)

**Branch:** `Phase2AlvinA2`. **PR title:** `infra: opt-in Hadoop profile, HDFS + YARN (A2)`.
**Precondition:** none. This doesn't depend on A1, but if A1 isn't merged yet, merge `origin/main` again once it is, before opening the PR.

### Steps

1. **`docker/hadoop/hadoop.env`:** copy the class lab's `hadoop.env`, then apply every override in CONTRACTS §7. Keep `CORE_CONF_fs_defaultFS=hdfs://namenode:9000`, and add `CORE_CONF_hadoop_http_staticuser_user=root` if it isn't there. Comment each override in one line saying why (VM size).
2. **`docker/hadoop/compose.hadoop.yml`:** 5 services named `namenode`, `datanode`, `resourcemanager`, `nodemanager` and `historyserver`, plus `hdfs-init`.
   - **Every Hadoop service:**
     - `profiles: ["hadoop"]`
     - `image: bde2020/hadoop-<service>:2.0.0-hadoop3.2.1-java8`
     - `container_name: polymarket-<service>`, `hostname: <service>`
     - `env_file: hadoop.env` (paths in an included file resolve from that file's folder)
     - the heap variable and `mem_limit` from CONTRACTS §7 and §8
     - the `curl -fs` health check
     - `restart: unless-stopped`
   - **`namenode` also sets `CLUSTER_NAME=polymarket`** in its `environment:`. The image's `run.sh` exits with "Cluster name not specified" without it.
   - **`SERVICE_PRECONDITION`:** as in the lab, so the start order is namenode, then datanode, then resourcemanager, then nodemanager and historyserver.
   - **Named volumes** `hadoop_namenode`, `hadoop_datanode` and `hadoop_historyserver`, declared in this file.
   - **Published ports:** 9870 and 9000 (namenode), 8088 (resourcemanager), 8188 (historyserver). DataNode 9864 and NodeManager 8042 stay internal.
   - **`hdfs-init`:**
     - one-shot, `profiles: ["hadoop"]`, the namenode image, the same `env_file`, `restart: "no"`
     - `depends_on: namenode: service_healthy` and `datanode: service_healthy`
     - The steps live in `docker/hadoop/hdfs-init.sh` (executable, `set -e`): `hdfs dfsadmin -safemode wait`, then `hdfs dfs -mkdir -p /polymarket/raw /polymarket/features /polymarket/models /spark-logs /spark/jars`, then `hdfs dfs -chmod -R 777 /polymarket /spark-logs /spark`.
     - Mount it with `./hdfs-init.sh:/hdfs-init.sh:ro` and use `command: ["/hdfs-init.sh"]`. Don't override `entrypoint:` and don't use `sh -c`; CONTRACTS §7 explains why.
     - exits 0, and is safe to re-run
3. **Client config for Spark,** in `docker/hadoop/conf/`: `core-site.xml`, `yarn-site.xml` and `hdfs-site.xml`, with exactly the properties in CONTRACTS §7. Roshit's Spark services mount this as `HADOOP_CONF_DIR`.
4. **Root `docker-compose.yml`:** add `include:` with `- docker/hadoop/compose.hadoop.yml` at the top level, after `name: polymarket`. Change nothing else.
5. **`.env.example`:** add a commented Hadoop block: `# COMPOSE_PROFILES=hadoop   # demo VM only (>=10 GB RAM)`. Then add `WEBHDFS_URL=http://namenode:9870` and `YARN_RM_URL=http://resourcemanager:8088` under a `# Container-side (Compose services)` comment (CONTRACTS §2).
6. **`docs/hadoop-setup.md`:** who needs it (the demo VM, at least 10 GB of RAM), how to enable it (`COMPOSE_PROFILES=hadoop` in `.env`, or `--profile hadoop`), the web UIs, the HDFS layout (CONTRACTS §4), the smoke tests below, lean mode for 7 GB VMs (CONTRACTS §8), and how to stop it (`docker compose --profile hadoop stop namenode datanode resourcemanager nodemanager historyserver`).
7. Add a "Hadoop" paragraph to `sql/README.md` linking `docs/hadoop-setup.md`, since HDFS is part of the storage layer.

### Acceptance

On the demo VM, run with everything up. On a 7 GB VM, check the default stack first, then use lean mode (CONTRACTS §8), which names the services so the rest stays stopped.

```
docker compose config --services | sort                         # no Hadoop services listed without the profile
docker compose up -d && docker compose ps --format '{{.Name}}' | grep -cE 'namenode|datanode|resourcemanager|nodemanager|historyserver'   # 0: the default stack starts no Hadoop container
# demo VM:   docker compose --profile hadoop up -d
# 7 GB VM:   docker compose stop puller loader consumer dashboard kafka 2>/dev/null; docker compose --profile hadoop up -d mysql cassandra namenode datanode resourcemanager nodemanager historyserver hdfs-init
docker compose --profile hadoop ps -a                           # namenode, datanode, resourcemanager, nodemanager, historyserver: (healthy); hdfs-init: Exited (0)
docker compose exec historyserver sh -c "cat /proc/[0-9]*/cmdline | tr '\\0' ' '" | grep -o 'Xmx[0-9]*m' | tail -1   # Xmx256m: the heap setting took effect (the image may have no ps)
curl -fs http://localhost:9870/ >/dev/null && echo NN-UI-OK     # NN-UI-OK
curl -fs http://localhost:8088/ws/v1/cluster/nodes | python3 -m json.tool | grep -E '"state"|"availMemoryMB"'   # RUNNING, about 2560
docker compose exec namenode hdfs dfs -ls /polymarket           # raw, features, models
f=$(ls data/outbox/processed/*.jsonl | head -1); docker compose cp "$f" namenode:/tmp/smoke.jsonl
docker compose exec namenode sh -c 'hdfs dfs -put -f /tmp/smoke.jsonl /tmp-smoke.jsonl && hdfs dfs -cat /tmp-smoke.jsonl | head -c 200 && hdfs dfs -rm /tmp-smoke.jsonl'   # prints JSON, then "Deleted"
docker compose exec resourcemanager yarn jar /opt/hadoop-3.2.1/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.2.1.jar pi 2 10   # ends with "Estimated value of Pi is 3.8..."; job SUCCEEDED
docker stats --no-stream --format "{{.Name}} {{.MemUsage}}" | grep polymarket-   # paste it; every Hadoop container under its cap
docker compose --profile hadoop up hdfs-init; echo "exit=$?"   # exit=0 again: idempotent
```

**Done when** all of the above match and `docs/hadoop-setup.md` is written. Paste the `pi` output and the `docker stats` table into your report.

---

## A3 (wave 3): Final architecture diagram

**Branch:** `Phase2AlvinA3`. **PR title:** `docs: final architecture diagram (A3)`.
**Precondition:** `docker/hadoop/compose.hadoop.yml`, `spark-jobs/submit.sh`, `scripts/schedule_scorer.sh` and `ingestion/archive_hdfs.py` are all on `origin/main` (CONTRACTS §9), so you draw what was actually built.

### Steps

1. Copy `Assignments/architecture-phase-01-v2.drawio` to `Assignments/phase-02/deliverables/architecture-final.drawio`, and edit it as text (it's XML). By the time the precondition passes, every container in CONTRACTS §1 is merged; draw all of them.
   - **Boundaries:** the Ubuntu VM and Docker boundaries, plus a dashed "hadoop profile (demo VM)" group.
   - **Every container** from CONTRACTS §1, labelled with its role. Group the one-shots into one small box.
   - **Inputs:** the 3 Polymarket APIs (Gamma markets and rules text, CLOB order books, Data API trades).
   - **Outputs:** the dashboard pages, `flagged_windows`, `model_runs`, and the HDFS models and features.
   - **Numbered flows:**
     - API → puller → JSONL files → loader → Kafka (3 topics) → consumer → Cassandra (trades, snapshots) and MySQL (markets)
     - scheduler → Spark job on YARN, reading Cassandra and MySQL and writing MySQL and HDFS
     - puller files → `hdfs-archiver` → HDFS raw
     - MySQL, Cassandra, Kafka, HDFS and YARN → dashboard
   - **Data-type tags:** Structured (MySQL, flags, metadata), NoSQL / semi-structured (the Cassandra trade log), **Unstructured** (the rules text in MySQL `markets.rules_text`, and the raw JSON in HDFS).
   - **Stakeholder interaction points**, from [`business-requirements.md`](../business-requirements.md) §4:
     - upstream: Polymarket APIs, data engineering (runs the stack), listings (rules text), compliance policy (threshold)
     - downstream: analysts (dashboard queue), investigations and legal (trace to raw trades), CRO and CFO (KPIs), CFTC
   - **Framing note:** "flags are statistically unusual windows for human review, not evidence of manipulation".
   - The OPEN box today lists k, REST vs WebSocket, and category. Remove k (settled by the 2026-11-19 elbow-rule decision in `STATUS.md`). Keep REST vs WebSocket and category, because no decision settles them; don't resolve them on your own.
   - Heads-up (README "Known risks"): no dashboard view shows the CRO/CFO KPIs yet. Draw that touchpoint as what actually exists (KPIs reported from the review data), not a dashboard page.
2. Export `architecture-final.svg` and `architecture-final.png` alongside it. Roshit's VM has no draw.io, Inkscape or rsvg-convert.
   - **If draw.io desktop is installed:** `drawio -x -f svg` and `-f png`.
   - **Otherwise, SVG:** start from `Assignments/architecture-phase-01-v2.svg` (hand-written SVG) and edit it as text to match the new .drawio. Keep its arrowhead markers, boundary panels and legend style.
   - **Otherwise, PNG:** convert the SVG in a throwaway container: `docker run --rm -v "$PWD/Assignments/phase-02/deliverables:/w" debian:stable-slim sh -c 'apt-get update -qq && apt-get install -y -qq librsvg2-bin >/dev/null && rsvg-convert -w 2400 /w/architecture-final.svg -o /w/architecture-final.png'`.
   - **Then:** add `Human check: open the .drawio at app.diagrams.net and confirm it matches the SVG`.
3. **`.vsdx` (the brief says Visio):**
   - draw.io desktop: `drawio -x -f vsdx architecture-final.drawio`.
   - Otherwise: app.diagrams.net, then File → Export as → VSDX.
   - If no tool is available to your agent, add a `Human check:` line to your report saying Alvin must export the .vsdx by hand, and leave the .drawio and .svg committed.
4. Check the diagram against the Architecture Design rubric row ("well structured, clear definition of inputs & outputs, highlights platforms in scope and their purpose"). Write one line per rubric phrase in your report, pointing at where the diagram satisfies it.

**Done when** the .drawio, .svg and .png (and the .vsdx, or a recorded human step) are committed, every container in `docker compose --profile hadoop config --services` appears on the diagram, and the PR is open.
