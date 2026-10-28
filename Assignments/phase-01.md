# Phase 01 Tracker

**Due:** Wednesday, Oct 28, 2026, 6 pm CT (moved from Oct 14), to the D2L Dropbox. The final drafts of the diagram and business requirements are due again in Phase 2 (Dec 2).

**Sources:** [`project-summary.docx`](../docs/course/project-summary.docx), [`rubric-phase1.docx`](../docs/course/rubric-phase1.docx), and the professor's instruction that the Python and Hadoop containers come before Kafka/Cassandra next week.

## Status

| # | Deliverable | Format | Owner | Status | Details |
|---|---|---|---|---|---|
| 1 | Idea | In the root README | Team | Done | [§1](#1-idea) |
| 2 | Architecture diagram | Visio | TBD | SVG done; source labels and `.vsdx` still pending | [§2](#2-architecture-diagram), [`architecture-phase-01.svg`](architecture-phase-01.svg) |
| 3 | Business requirements | Word, ~1 page | TBD | Draft v2 written; team review, then into Word | [§3](#3-business-requirements), [`business-requirements.md`](business-requirements.md) |
| 4 | Python container | Docker | Roshit | Done (2026-10-28, PRs #9–#13): one image, `docker/python/Dockerfile`, runs the puller, loader, consumer, dashboard and scorer as Compose services | [§4](#4-python-container) |
| 5 | Hadoop container | Docker | TBD | Not started. Moved to an opt-in Compose profile for Phase 2 (STATUS.md, 2026-10-22); confirm with the professor | [§5](#5-hadoop-container) |

Status values: Not started · In progress · In review · Done

**Supporting work (not graded):** the [data puller](#6-data-puller) reached its first milestone on 2026-10-09. Live Polymarket data now lands in local JSONL files, and the later pipeline stages will build on those files.

## Open questions

| # | Question | Ask | Until answered |
|---|---|---|---|
| Q1 | Do the Python and Hadoop containers add to Kafka/Cassandra/MySQL, or replace some of them? We haven't covered them in class yet. | Professor | Build them as extra Compose services. That leaves the existing three untouched and works under either answer. |
| Q2 | Which containers count toward the brief's "3 Docker containers" for the proof of concept? | Professor | Depends on Q1 |
| Q3 | Hadoop topology: one container, or separate NameNode / DataNode / ResourceManager / NodeManager containers? | Professor / class lab | Match whatever the class Hadoop lab uses |
| Q4 | Python: one shared container for producer, consumer and dashboard, or one per component? | Team | **Resolved 2026-10-22:** one shared image, one Compose service per component |
| Q5 | Who loads Gamma market metadata and rules text into MySQL? No component owns this today. | Team | **Resolved 2026-10-22:** the loader publishes `data/metadata/markets.json` to `polymarket-markets`, and the consumer upserts `markets`, including `rules_text`. Update flow F5 on the diagram. |
| Q6 | How do order-book snapshots fit downstream? The puller collects snapshots and trades. The puller spec sends snapshots to Kafka topic `polymarket.snapshots` and a detector that writes to Cassandra. The README design sends trades to `polymarket-trades`, then Cassandra, Spark, and MySQL. | Team | **Resolved 2026-10-22:** snapshots go to `polymarket-snapshots` → Cassandra `snapshots_by_market`, and the newest valid one refreshes `markets.current_odds`. |

Still open from the [architecture draft](../docs/proposal/architecture-draft.pdf) §8: REST polling vs WebSocket, the final `k` for K-means, and the category field. On the category field: Gamma gives each *event* a list of tags (e.g. Politics, Crypto, Sports) but no single category. The demo derives one from the tags, but the decision is still the team's.

### Decisions

- **2026-10-09: Spark runs on Hadoop.** YARN runs the Spark batch job and HDFS holds staging data and model output. Spark still reads trades from Cassandra and metadata from MySQL, and writes flagged windows to MySQL. Decided by Roshit (Spark/ML owner). Now reflected in the root `README.md` and the diagram. Not yet in `spark-jobs/README.md` or the architecture draft.
- **2026-10-09: The data puller lives in `scripts/` and collects both snapshots and trades.** Snapshots follow the puller spec. Trades are added so the trade-based K-means features stay possible. Decided by Roshit. See §6.
- **2026-10-09: The local scorer prototype stands in for Spark until Hadoop exists.** `spark-jobs/score_windows_local.py` (pandas/numpy) reads the puller's files and writes `flagged_windows` to MySQL. It uses per-market baselines for every feature, and scores by distance to the nearest *large* K-means cluster. The reasoning is in `spark-jobs/README.md`. It fed the first end-to-end dashboard demo. Decided by Roshit.

---

## 1. Idea

From the root [`README.md`](../README.md) and the [architecture draft](../docs/proposal/architecture-draft.pdf).

**Polymarket Market Surveillance Dashboard** is a platform that ingests live Polymarket trade data, flags statistically unusual trading windows, and shows them on a dashboard for review.

- **Problem:** prediction markets produce a constant stream of public trading data, but no accessible tool surfaces unusual trading as it happens.
- **Who it serves:** researchers, journalists and traders who want to see which markets show unusual activity without watching order books. Polymarket is the upstream data source.
- **How:** Polymarket public APIs → Kafka → Cassandra → Spark on Hadoop (K-means on per-market time windows) → MySQL → dashboard.
- **Framing:** a flag means "worth a closer look," not proof of manipulation. There is no labelled dataset to validate against, so validation is manual spot-checks only.

---

## 2. Architecture diagram

**Brief:** "Diagram of key architectural components and data flows including stakeholder interaction points (Ubuntu, Docker, Kafka, Apache Cassandra DB, MySQL DB)." The brief requires Visio.

The diagram is [`architecture-phase-01.svg`](architecture-phase-01.svg). The spec it was drawn from and the PNG export were removed on 2026-10-09, leaving the SVG as the single source.

- [x] Draw following the spec. Landed 2026-10-09 as [`architecture-phase-01.svg`](architecture-phase-01.svg).
- [x] Leave Q1–Q5 marked OPEN on the diagram (all five are shown)
- [x] Fix review items 1–5 below and re-export the PNG (2026-10-09)
- [ ] Produce a `.vsdx`. Visio is not installed in the current build environment; the editable SVG is available to open in Visio as a starting point.
- [x] Re-check the SVG and PNG against the spec's "Before you submit" list (2026-10-09)

### Diagram review (2026-10-09)

**Covered:**
- all 12 elements (E1–E12) and all 12 numbered flows (F1–F12)
- the Ubuntu VM and Docker boundaries
- INPUT and OUTPUT callouts
- Structured / NoSQL / Unstructured tags
- Kafka and Spark MLlib named
- upstream, downstream and operator stakeholders
- the OPEN-items box, the legend, and the "flagged for human review" framing

**Corrections made (2026-10-09):**
1. **Arrowheads:** added visible vector arrowheads to the exported diagram and set marker units to `userSpaceOnUse`. F7 and F9 now visibly point in opposite directions.
2. **Boundary subtitles:** added background panels so the dashed Ubuntu and Docker borders do not run through their subtitles.
3. **F1 label:** moved the label fully inside the Docker boundary and widened it to fit "REST poll (WebSocket OPEN)".
4. **F10 route:** moved the MySQL → Dashboard query below and around the Hadoop group.
5. **HDFS data tag:** added the Structured tag.
6. **Native `.vsdx`:** still pending; see the checklist above.

**Still needed on the diagram (re-checked 2026-10-09):**
- A `.vsdx` file (see the checklist above).
- Updated source labels, which don't depend on Q6:
  - Box E1 should read "Polymarket public APIs: Gamma (markets, rules text) · CLOB (order books) · Data API (trades)".
  - The Producer should read "Polls Polymarket every 30 s: order-book snapshots + trades".
  - F2 should read "snapshots + trades (JSON)".

**Content to revisit once Q6 is settled:**
- The diagram shows the Producer polling Gamma for trades and sending them straight to Kafka.
- Collection actually uses three APIs: Gamma for the market list, CLOB for order books, and the Data API for trades. It also goes through a file stage: puller, then JSONL files, then a loader, then Kafka.


---

## 3. Business requirements

**Brief:** a Word document of roughly one page covering:
- the overall use case
- what the platform needs to do, and why
- who it serves, and why

**Rubric (Proficient):** requirements are "clear and … digestible & actionable by a data architecture team." The Stakeholder Support row also needs upstream and downstream stakeholders represented.

The draft is in [`business-requirements.md`](business-requirements.md). Version 2 (2026-10-09) replaces the longer draft that used to sit here. It adds a "Done when" check to every requirement so each one is testable, and records how each stakeholder interacts with the platform. It also reflects what's built: the three Polymarket APIs, file-based collection, Spark on YARN, and the HDFS archive.

- [ ] Team reviews `business-requirements.md`
- [ ] Paste into Word, check it fits one page, and submit the `.docx`

---

## 4. Python container

**Why:** the professor wants a Python container before the class covers Kafka/Cassandra next week. **Done:** [`docker-compose.yml`](../docker-compose.yml) defines it (merged 2026-10-28).

**Proposed role (team to confirm, Q4):** run the team's Python code, meaning the ingestion producer, the streaming consumer, and the dashboard. Two things are ready to run here:
- the data puller, `scripts/pull_polymarket.py`. It needs only the root `requirements.txt` and outbound HTTPS, which makes it the simplest real workload.
- Kevin's Streamlit app on the `Dashboard` branch, which has its own `requirements.txt`.

- [ ] Confirm with the professor what the Python container must show for Phase 01 (Q1, Q2)
- [x] Decide one shared container or one per component (Q4), and where its `Dockerfile` lives: one image, `docker/python/Dockerfile`
- [x] Write a `Dockerfile` on an official Python image, Python 3.10+ (the build plan's minimum): `python:3.11-slim`
- [x] Add it as a service in `docker-compose.yml`. This is a shared root file, so make it its own PR: #10
- [x] Read connection settings from `.env`. Inside Compose, use service names (`kafka:29092`, `cassandra:9042`, `mysql:3306`), not `localhost`.
- [x] Smoke test that connects to MySQL from inside the container: `./scripts/preflight.sh --running`, plus the consumer and dashboard reaching `mysql:3306`

**Done when:**
- `docker compose up -d` builds and starts it alongside the existing services
- `docker compose exec <service> python --version` prints 3.10 or later
- the smoke-test script reaches `mysql:3306` from inside the container

---

## 5. Hadoop container

**Why:** the professor wants a Hadoop container before Kafka/Cassandra. Spark will run on it (see Decisions). Nothing in `docker-compose.yml` defines it yet.

**Role:** YARN runs the Spark batch job, and HDFS stores staging data and model output.

- [ ] Confirm with the professor or the class lab which image and topology to use (Q3)
- [ ] Add the service(s) to `docker-compose.yml` with a named volume for HDFS data, as its own PR
- [ ] Check VM memory. Hadoop alongside Kafka, Cassandra and MySQL is a lot for one VirtualBox VM, so confirm each teammate's VM RAM before adding it to everyone's default `docker compose up`.
- [ ] HDFS smoke test: put a file, list it, and read it back. A puller file from `data/outbox/ready/` is a good test file, since the puller spec plans to archive those in HDFS.
- [ ] YARN smoke test: run one of Hadoop's bundled example jobs
- [ ] Later (spark-jobs): submit a hello-world Spark job to YARN

**Done when:**
- the NameNode web UI (port 9870) and ResourceManager web UI (port 8088) load
- `hdfs dfs -put`, `-ls` and `-cat` work end to end
- a bundled example job completes on YARN

---

## 6. Data puller

**Status:** first milestone done on 2026-10-09 (Roshit). This isn't a graded deliverable. It's the first check that real API data flows, and the later stages build on its files.

- **Spec:** [`docs/polymarket-data-puller-spec.md`](../docs/polymarket-data-puller-spec.md). Its implementation notes list where the script goes beyond the spec.
- **Script:** [`scripts/pull_polymarket.py`](../scripts/pull_polymarket.py). Run instructions are in the root README under "Data puller".
- **Output:** one `snapshots_*.jsonl` file per cycle, with one YES-book snapshot per market, and a `trades_*.jsonl` file whenever there were new trades. Files go to `data/outbox/ready/`, which is gitignored.

**Verified on 2026-10-09, against the live API:**
- **Discovery:** 10 markets were selected from 10 different events, sorted by 24-hour volume.
- **Snapshots:** a 3-cycle run produced 3 files of 10 records each. Every valid quote matches its source book, and midpoint and spread recompute exactly.
- **Trades:** the 1 trade captured in the run window was exactly the 1 trade the API reports for that window.
- **Failure handling:** timeouts, HTTP 404 and 429, and empty, crossed or garbage books all produce invalid records, never invented prices. An interrupted write never exposes a partial file. Ctrl+C keeps completed files. A slow cycle skips slots instead of bursting. Repeated trades are dropped across cycles.
- **Expected data behaviour:**
  - A market that stops trading stays in the files, marked invalid. During the run, the Trump/Nobel market had no bids right after the prize announcement.
  - Quiet markets can go several 30-second cycles without a trade.

**Local end-to-end demo (2026-10-09):**
- `backfill --hours 24` pulled 4,673 real trades for the 10 markets.
- The local scorer flagged 39 of 864 fifteen-minute windows.
- Kevin's unmodified dashboard showed them from a local MySQL.
- One top flag is a useful talking point: two different Iran markets spiked in the same 15 minutes (Oct 8, 16:15 UTC).
- The steps are in the root README under "Local end-to-end demo".

**Next, from the spec's work order:**
- [ ] Collect a longer dump: `--cycles 40`, about 20 minutes
- [ ] Copy a sample into the VM
- [x] Build the file loader to publish the files to Kafka: `ingestion/producer.py` (#11), topics settled in Q6
- [x] Anomaly scoring and Cassandra output: consumer → Cassandra (#12), scorer reads Cassandra (#13)
