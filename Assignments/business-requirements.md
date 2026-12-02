# Business Requirements: Market Surveillance Triage Platform

CIS 641 · Fall 2026 · Phase 2 final · Team: Slava, Alvin, Roshit, Kevin

## 1. Summary, problem and the ask

We are the Market Integrity & Surveillance (MIS) team at Meridian Event Exchange, a CFTC-registered prediction-market exchange (fictitious) that must run automated trade surveillance ([17 CFR 38.156](https://www.ecfr.gov/current/title-17/chapter-I/part-38/subpart-C/section-38.156)). About 90% of firms say fewer than 1 in 10 alerts need action ([Acuiti](https://thefullfx.com/survey-sees-compliance-alert-fatigue/)); half of our 4 analysts' $545k a year goes to triage, and surveillance-gap fines reach $200M ([CFTC v. J.P. Morgan](https://www.cftc.gov/PressRoom/PressReleases/8914-24)). We ask the CRO, CFO and General Counsel for **$40k one-time and $32k a year**, netting **about $100k a year** (payback **~5 months**).

## 2. Solution and requirements

The platform ranks every 15-minute market window by how unusual its trading is, so analysts review the riskiest first. Public Polymarket data stands in for our order flow. Kafka streams it into Cassandra and MySQL; Spark MLlib K-means scores each window against its market's baseline; a dashboard shows the ranked queue. **Data:** structured (MySQL), NoSQL (Cassandra), unstructured (rules text).

| ID | The platform must | Done when |
|---|---|---|
| R1 | Poll trades, snapshots and metadata every 30 s | Each cycle writes a snapshot file (and trades if any); stopped markets are replaced |
| R2 | Publish every record to Kafka, keyed by market | A record reads back from its topic |
| R3 | Store raw trades in Cassandra by market and time | One query returns a market's trades for a range |
| R4 | Keep metadata, rules text, flags and model runs in MySQL | Each flag joins to its market |
| R5 | Score windows with Spark MLlib K-means; k by elbow per run | `model_runs` records k (typically 4–5) and costs |
| R6 | Score every 15 minutes, one run at a time | A run starts every 15 min and is recorded in `model_runs`; overlaps are skipped |
| R7 | Show ranked flags with evidence, model runs and stage health | Any flag traces to its raw trades |
| R8 | Run in Docker on Ubuntu, one Compose file; survive restarts | `docker compose up -d` is healthy on a 7 GB VM; survives a store outage and a reboot |

## 3. Stakeholders

| Stakeholder | Side | Where they interact |
|---|---|---|
| Polymarket APIs | Upstream | Polled read-only every 30 s |
| Data engineering | Upstream | Run the stack; Pipeline health page |
| Listings team | Upstream | Rules text shown beside every flag |
| Compliance policy owners | Upstream | Set the flag threshold and trade floor in `.env` (`SCORE_THRESHOLD` 2.0, `SCORE_MIN_TRADES` 3) |
| MIS analysts | Downstream | Flagged windows queue and Validation page |
| Investigations, Legal | Downstream | Drill from a flag to its raw trades |
| CRO, CFO, CFTC | Downstream | KPIs and audit trail from review records and `model_runs` |

## 4. Return on investment and KPIs

| Per year | Conservative | Expected | Optimistic |
|---|---|---|---|
| Triage time saved (15/25/35%) | $34k | $68k | $130k |
| Vendor upgrade and penalties avoided | $1k | $66k | $173k |
| Running cost | −$30k | −$32k | −$20k |
| **Net saving** (one-time $50k / $40k / $25k → payback) | **$5k** (~10 yr) | **$102k** (~5 mo) | **$282k** (~1 mo) |

**Monthly KPIs:** triage hours (−25%), flags reviewed in 24 h (95%), time to escalation, cost.

## 5. Constraints

- **A triage aid, not a detector:** a flag means "statistically unusual, worth a closer look", never proof of manipulation; analysts decide. No labelled data, so no precision or recall claims.
- **Limits:** one or two small trades in a quiet market can score high, so windows with fewer than 3 trades are scored but not flagged. Salaries, triage share, time saved, vendor spend and penalty odds are estimates. **Future work:** Spark on YARN with HDFS.
