# Final presentation outline (Phase 2, Dec 2)

**10 minutes, 10 slides, every member speaks.** The course brief says all members must be able to speak to the technical details, so each person presents what they built. The PowerPoint is Roshit's; build the slides from this outline. The live demo script is [`presentation-demo-script.md`](presentation-demo-script.md), and Q&A prep is in [`presentation-qa.md`](presentation-qa.md).

**Framing on every slide and in every answer:** a flag means a window's trading is *statistically unusual and worth a closer look*. Never say "fraud", "manipulation", "detects", "precision" or "recall".

## Running order

| # | Slide | Speaker | Time | Clock | Rubric row it earns |
|---|---|---|---|---|---|
| 1 | The problem and the ask | Roshit | 0:45 | 0:00–0:45 | Final Presentation (value story), Business Requirements |
| 2 | Who it serves: upstream and downstream | Kevin | 0:45 | 0:45–1:30 | Stakeholder Support |
| 3 | Architecture | Alvin | 1:00 | 1:30–2:30 | Architecture Design |
| 4 | Ingestion and streaming | Slava | 1:00 | 2:30–3:30 | Platform Complexity (event streaming) |
| 5 | Storage: MySQL and Cassandra | Alvin | 0:45 | 3:30–4:15 | Platform Complexity (heterogeneous DBs, structured + unstructured) |
| 6 | The ML layer: Spark MLlib K-means | Roshit | 1:00 | 4:15–5:15 | Platform Complexity (machine learning) |
| 7 | Live demo | Kevin | 3:00 | 5:15–8:15 | Final Presentation (capabilities demoed), Stakeholder Support |
| 8 | Value: ROI and KPIs | Roshit | 0:45 | 8:15–9:00 | Final Presentation (value creation), Business Requirements |
| 9 | What we learned | Slava | 0:45 | 9:00–9:45 | (Debrief deliverable) |
| 10 | Questions | All (Roshit moderates) | 0:15 + Q&A | 9:45–10:00 | — |

Two seconds of hand-over per slide are inside these times. If the demo runs long, slide 9 drops to one sentence.

**Speaking load:** Roshit 3 slides (1, 6, 8), Alvin 2 (3, 5), Slava 2 (4, 9), Kevin 2 (2, 7). The brief's suggested order gave slide 2 to Roshit; it moves to Kevin here because it's the dashboard's stakeholder view and evens out the speaking time. Swap it back if the team prefers.

---

## Slide by slide

### 1. The problem and the ask (Roshit, 0:45)
- **Headline:** "Surveillance analysts drown in alerts: rank the riskiest market windows first."
- We are the Market Integrity & Surveillance team of a fictitious CFTC-registered prediction-market exchange that must run automated trade surveillance (17 CFR 38.156).
- About 90% of firms say fewer than 1 in 10 alerts need action. Half of our 4 analysts' $545k a year goes to triage.
- The ask: **$40k one-time, $32k a year**, saving about **$100k a year net** (payback about 5 months).
- Source: BRD §1.

### 2. Who it serves (Kevin, 0:45)
- **Headline:** "Every stakeholder has a place where they meet the platform."
- Upstream: Polymarket APIs (polled read-only every 30 s), data engineering (Pipeline health page), the listings team (rules text beside every flag), compliance policy owners (they set the flag threshold and trade floor in `.env`: `SCORE_THRESHOLD` 2.0, `SCORE_MIN_TRADES` 3).
- Downstream: MIS analysts (the Flagged windows queue and Validation page), Investigations and Legal (drill from a flag to its raw trades), CRO, CFO and CFTC (KPIs and the audit trail from review records and `model_runs`).
- Visual: the BRD §3 stakeholder table, with a dashboard page name next to each row.
- Source: BRD §3; dashboard pages.

### 3. Architecture (Alvin, 1:00)
- **Headline:** "One Compose file, 11 services, data flows one way."
- Visual: the final A3 diagram. Polymarket APIs → puller files → Kafka (3 topics) → consumer → Cassandra + MySQL → Spark MLlib scorer → MySQL → Streamlit dashboard. Hadoop (HDFS + YARN) is drawn dashed as "future work".
- Inputs and outputs per container, and the data type on each arrow (JSONL files, Kafka records, CQL rows, SQL rows, Parquet features and the saved model).
- Runs on Ubuntu in Docker; the default stack fits a 7 GB VM.
- Source: A3 diagram; `README.md` architecture block; CONTRACTS §1.

### 4. Ingestion and streaming (Slava, 1:00)
- **Headline:** "Files first, then Kafka: nothing is lost, everything can be replayed."
- The puller polls Gamma (markets), CLOB (order books) and Data API v2 (trades) every 30 s and writes JSONL files. The loader publishes them to Kafka, keyed by `market_id`: `polymarket-trades`, `polymarket-snapshots`, `polymarket-markets`, 3 partitions each.
- The consumer (group `polymarket-sink`) writes Cassandra and MySQL, and waits and retries when a store is down instead of crash-looping (S1).
- Story beat: Polymarket retired Data API v1 on Nov 5. We moved to v2 (S0), and a 24-hour backfill refilled Cassandra through the same files → Kafka path.
- Source: S0, S1 and S2 PRs; `docs/polymarket-data-puller-spec.md`.

### 5. Storage (Alvin, 0:45)
- **Headline:** "The right store for each shape of data."
- Cassandra `trades_by_market`, keyed `((market_id), traded_at, record_id)`: append-heavy raw trades; one partition read gives a market's trades for a time range.
- MySQL: `markets` (structured metadata plus **`rules_text`, the unstructured data**), `flagged_windows`, and `model_runs` (one row per scoring run: k, elbow costs, cluster shares, counts).
- `mysql-migrate` applies new tables to existing volumes on every `up` (A1).
- Source: `sql/`; CONTRACTS §5.

### 6. The ML layer (Roshit, 1:00)
- **Headline:** "Spark MLlib K-means scores every 15-minute window against its market's own baseline."
- Six features per (market, 15-minute window), each z-scored against that market's own baseline: log volume, log trade count, unique wallets, price volatility, absolute price change, plus the largest-trade share. A market needs at least 8 active windows to have a baseline. K-means with k chosen by the elbow rule each run. Windows far from their cluster centre score high; a score ≥ 2.0 is flagged.
- Runs in Spark local mode in its own container (`spark-scorer`). Parity with the pandas prototype: features match to 1.4e-13, and 17–20 of the top 20 flags overlap.
- K-means was compared with a Gaussian mixture, Isolation Forest and PCA (Nov 28) and was the most stable; it's also native to MLlib.
- Spark on YARN with HDFS is future work: the demo VM is ARM, and the Hadoop images are amd64 only.
- Source: R1 report; README update 2026-11-29.

### 7. Live demo (Kevin, 3:00)
- Pipeline health → Flagged windows → Market drill-down (raw trades from Cassandra, rules text) → Model page (elbow, k) → `e2e_check.py --flagged` in the terminal.
- Fresh live trades from the last 24 hours, scored by the scheduler every 15 minutes (S3).
- Word for word, with a backup for every step: [`presentation-demo-script.md`](presentation-demo-script.md).

### 8. Value: ROI and KPIs (Roshit, 0:45)
- **Headline:** "About $100k a year net, paid back in about 5 months."
- The BRD §4 table: conservative $5k, expected $102k, optimistic $282k net a year.
- Monthly KPIs: triage hours (−25%), flags reviewed within 24 h (95%), time to escalation, cost. Today the dashboard counts reviewed windows; the CRO/CFO KPIs come from the review records and `model_runs`.
- Source: BRD §4.

### 9. What we learned (Slava, 0:45)
- One line each from the debrief (S5, after the review corrections on #23):
  - **Went well:** file-first ingestion made the v1 → v2 recovery a backfill, not a rebuild; written contracts let four people work in parallel.
  - **Could have gone better:** external drift (an API retired on Nov 5, caught on Nov 22); VM limits pushed Hadoop to future work.
  - **Would change:** keep the Oct 22 plan (Spark local, Hadoop optional), and smoke-test live APIs daily.
- Source: `deliverables/debrief.md`.

### 10. Questions (all, Roshit moderates)
- Roshit hands each question to the owner of that component. The prepared answers are in [`presentation-qa.md`](presentation-qa.md).

---

## Rubric coverage check

| Rubric row (20 pts) | Earned on slides |
|---|---|
| Business Requirements | 1, 8 (and the BRD itself) |
| Architecture Design | 3, 5 (and the A3 diagram) |
| Final Presentation: capabilities demoed live, value story | 1, 7, 8 |
| Platform Complexity: MySQL + Cassandra, structured + unstructured, Kafka, Spark MLlib | 4, 5, 6, 7 |
| Stakeholder Support: upstream and downstream in BRD, diagram and platform | 2, 3, 7 |

## Before the dry run

- Roshit: slides from this outline (PowerPoint).
- Alvin: the A3 diagram exported as an image for slide 3.
- Slava: confirm slide 9's three lines against the final debrief.
- Kevin: at T-15, check the Model page shows a scheduled run under 15 min old (or run `docker compose run --rm --no-deps spark-scorer`), then fill the `[…]` values in the demo script from it.
