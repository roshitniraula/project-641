# Live demo script (slide 7, Kevin, 3:00)

Word for word, with the exact clicks from [`docs/demo-runbook.md`](../../../docs/demo-runbook.md). Every step has a backup line: if the page doesn't load within about 5 seconds, say the backup line and switch to that screenshot (see "Backup material" below). Values in `[…]` come from the T-15 scoring run on the demo VM; fill them in at the dry run.

**Before you start:** the stack is up, the scheduler's last run is under 15 min old (Model page), every page has been opened once (the first load takes about 14 s), the sidebar is set to **Time range: Last 24 hours**, and a terminal is open at the repo root with a large font. The browser starts on **Pipeline health**.

---

### Step 1 · Pipeline health (0:00–0:30)
**Click:** nothing; you're already on *Pipeline health*. Point down the stage table.

> "This is the platform running live on one VM. Each row is a stage of the pipeline. Stage 0: the puller has written [N] files from the Polymarket APIs. Stage 1: they're in Kafka, and 1b shows the consumer's lag. It's zero, so everything published has been stored. Stage 2: Cassandra holds [25,000] raw trades. Stage 3: MySQL holds the results. Stage 4: the last Spark model run succeeded [M] minutes ago. HDFS and YARN show 'not running' because Hadoop is an opt-in profile; it's future work."

**Backup:** "Here's the same page from our dry run." → screenshot 1.

### Step 2 · Flagged windows → drill-down (0:30–1:15)
**Click:** sidebar → **Flagged windows**. Pause on the KPI row. Click the **first row** of *Highest-scoring windows* → **Open drill-down →**.

> "This is the analyst's queue. Every 15-minute window of trading in the last day, ranked by how statistically unusual it was. [3] windows crossed the threshold. The top one scored [9.3]. Flagged doesn't mean wrongdoing; it means 'look here first.' Let's open it."

**Backup:** "This is the queue as of this morning." → screenshot 2.

### Step 3 · Market drill-down (1:15–1:45)
**Click:** point at *What made this window unusual*, then *Window details* (the `run_id` row). Click **Fetch raw trades from Cassandra**. Open the **Market rules / description (unstructured text)** expander.

> "Here's why it stood out: these bars show where this window sits against every other window. This is the Spark run that flagged it. Now the evidence: these are the raw trades straight from Cassandra, and Spark counted the same number, so the numbers tie out. And this is the market's rules text from MySQL, our unstructured data, so the analyst sees what the market actually resolves on."

If a flag has only a few trades, add: "Windows need at least 3 trades to be flagged at all. This one is small in dollars but unusual for this quiet market. That's exactly what an analyst checks and often dismisses."

**Backup:** "Here's the trace from the dry run: two trades, and the counts match." → screenshot 3.

### Step 4 · Model page (1:45–2:20)
**Click:** sidebar → **Model**. Point at the KPI row, then the elbow chart's red circle, then the cluster-shares bars.

> "This is the ML layer. Each scoring run is Spark MLlib K-means. The last run used [spark-local], chose k = [4] and scored [192] windows. k is chosen automatically where this cost curve bends: more clusters past here barely help. These bars show how windows split across clusters. The tiny cluster is marked small, and its windows are measured against the nearest large one."

**Backup:** "This is the model run from this morning's dry run." → screenshot 4.

### Step 5 · End-to-end check (2:20–3:00)
**Click:** switch to the terminal and run:
```
docker compose run --rm --no-deps --entrypoint python dashboard scripts/e2e_check.py --flagged
```

> "Last, one real trade from today, traced through every stage automatically. It's in the puller's file, Kafka has it with zero lag, Cassandra has the row, MySQL has its market and rules text, a model run scored it, and here's the flagged window it landed in. Six passes. HDFS is skipped because it's future work. That's the whole pipeline, end to end."

It takes about 7 s. **Backup:** "Here's the output we captured an hour ago." → screenshot 5.

> Hand-over: "Back to Roshit for what this is worth."

---

## Backup material (capture on the demo VM at the dry run)

Take these on the **demo VM** with the stack in its demo state (fresh data, scored by the scheduler). Dec 2 captures from the demo VM are on the deck's backup slides A1–A4. Dec 1 versions from Kevin's VM are in `~/demo-backup-2026-12-01/` on that VM, as a fallback only.

| # | Screenshot | How |
|---|---|---|
| 1 | Pipeline health, stage table (stages 0–4 🟢, 5–6 ⚪) | Pipeline health page |
| 2 | Flagged windows: KPI row and the top of the table | Flagged windows, Last 24 hours |
| 3 | Market drill-down after **Fetch raw trades**, rules expander open | top flagged window |
| 4 | Model page: KPIs, elbow with k marked, cluster shares | Model page |
| 5 | `e2e_check.py --flagged` terminal output, `RESULT: PASS` | terminal |
| 6 | Validation page (only if asked about validation) | Validation page |
| — | YARN UI with a FINISHED Spark app; HDFS `/polymarket` | only if the Hadoop stretch goal happens |

- Human check: record a 3-minute narrated screen capture of this script on the demo VM on Dec 1, and keep it on two laptops.
- Human check: at the dry run, time each step with a stopwatch and paste the times into `reports/kevin.md`.
