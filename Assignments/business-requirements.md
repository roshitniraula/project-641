# Business Requirements — Market Surveillance Triage Platform

CIS 641 · Fall 2026 · Phase 1 · Team: Slava, Alvin, Roshit, Kevin. The live copy is the [Claude doc](https://claude.ai/artifact/8Q22VpBfi2vpT84cqtytpG); export it to Word for D2L. This file mirrors it.

## 1. Executive summary and the ask

We are the Market Integrity & Surveillance (MIS) team at Meridian Event Exchange, a CFTC-registered prediction-market exchange (fictitious, for this project). Federal rules require us to run automated trade surveillance ([17 CFR 38.156](https://www.ecfr.gov/current/title-17/chapter-I/part-38/subpart-C/section-38.156)).

We ask the Chief Regulatory Officer, CFO and General Counsel to fund a triage platform: **$40k one-time and $32k a year to run**. In the expected case it saves **about $100k a year net** and pays for itself in **about 5 months**. Even the conservative case covers its own running cost.

## 2. The problem and what it costs

Most of our analysts' time goes to alerts that need no action, while one missed case can cost far more than the whole team.

- **Alert overload:** about 90% of firms say fewer than 1 in 10 surveillance alerts need action, and sell-side analysts spend 30+ hours a week closing alerts by hand ([Acuiti](https://thefullfx.com/survey-sees-compliance-alert-fatigue/)).
- **Analyst time:** our 4 analysts cost about $545k a year fully loaded, and about half of that goes to triage (team figures are assumptions).
- **Penalties:** regulators have fined firms $1M–$200M for surveillance gaps, e.g. [CFTC v. J.P. Morgan](https://www.cftc.gov/PressRoom/PressReleases/8914-24) ($200M, 2024) and [FINRA v. Velocity Clearing](https://www.mofo.com/resources/insights/251008-automated-system-monitoring-failures-lead-to-1-million-finra-fine) ($1M, 2025).
- **The risk is real:** a new Polymarket account allegedly turned about $33K into about $400K by betting on Maduro's removal using classified information ([CNBC](https://www.cnbc.com/2026/04/23/doj-soldier-polymarket-bets-venezuela-maduro.html); charged, not proven). One trader dominating a quiet market is exactly the pattern we rank first.

## 3. Solution

The platform ranks every 15-minute market window by how unusual it is, so analysts review the riskiest windows first instead of clearing alerts in arrival order.

It polls public Polymarket data every 30 s. That data stands in for our own order flow, and it also gives early warning on the same events traded elsewhere. Kafka streams the data into Cassandra and MySQL. A K-means model scores each window against that market's own baseline, and a dashboard shows the ranked list with the evidence behind each flag.

**Data:** structured market metadata, order-book snapshots and flags (MySQL); a structured NoSQL trade log (Cassandra); unstructured contract rules text.

## 4. Stakeholders

| Stakeholder | Side | How they interact | What they need |
|---|---|---|---|
| Polymarket public APIs | Upstream | Gamma (markets, rules text), CLOB (order books), Data API (trades), polled read-only | A modest request rate; public data only |
| Market data engineering | Upstream | Runs the Docker stack, Kafka and the stores | A reproducible stack and re-runnable jobs |
| Listings team | Upstream | Writes each contract's rules text | Rules text shown beside every flag |
| Compliance policy owners | Upstream | Set review procedures and the score threshold | A threshold they can tune |
| MIS surveillance analysts | Downstream | Work the dashboard queue daily | Ranked flags with features and raw trades |
| Investigations and Legal | Downstream | Receive escalated cases | Every flag traceable to its raw trades |
| Chief Regulatory Officer, Regulatory Oversight Committee | Downstream | Review surveillance coverage | A record that flags are reviewed within 24 h |
| CFO | Downstream | Owns the budget line | Monthly cost against savings |
| CFTC | Downstream | Rule-enforcement reviews | Documented, working surveillance |

## 5. Requirements

R1–R4, R6 and R7 run in the Phase 1 prototype. R5 runs as a Python K-means prototype and moves to Spark MLlib in Phase 2.

| ID | The platform must | Done when |
|---|---|---|
| R1 | Every 30 s, collect order-book snapshots, new trades and market metadata for the watched markets, one complete file per cycle | Each cycle writes a complete file; failed requests are recorded, never filled in |
| R2 | Publish every record to Kafka, keyed by market | A published record can be read back from its topic |
| R3 | Store raw trades in Cassandra, partitioned by market and ordered by time | One query returns a market's trades for a time range |
| R4 | Keep market metadata, rules text and flags in MySQL | The dashboard query returns each flag joined to its market |
| R5 | Score per-market 15-minute windows (trade count, volume, volatility, largest-trade share, unique wallets) with K-means, and flag the unusual ones | A run writes flagged windows with their score and features |
| R6 | Show flags ranked by score, with features, rules text and raw trades | An analyst can trace any flag back to its raw trades |
| R7 | Run every service in Docker on Ubuntu from one Compose file | `docker compose up` on a fresh VM reaches healthy services |

## 6. Return on investment and KPIs

The expected case nets about $102k a year, mostly from analyst time and an avoided vendor upgrade.

| Per year | Conservative | Expected | Optimistic |
|---|---|---|---|
| Analyst triage time saved (15% / 25% / 35%) | $34k | $68k | $130k |
| Vendor licence upgrade avoided | $0 | $60k | $150k |
| Lower penalty exposure (expected value) | $1k | $6k | $23k |
| Running cost (cloud + 0.1–0.15 engineer) | −$30k | −$32k | −$20k |
| **Net saving** | **$5k** | **$102k** | **$282k** |
| One-time build → payback | $50k → ~10 yr | $40k → ~5 mo | $25k → ~1 mo |

We will report four KPIs monthly to the CRO and CFO:

- Analyst hours per week spent on triage (target: −25% within one quarter)
- Share of flags reviewed within 24 h (target: 95%)
- Median time from a flag to an escalation decision
- Platform cost per month against budget

## 7. Constraints

- **A triage aid, not a detector.** A flag means "worth a closer look," not proof of manipulation; an analyst makes every call. No labelled data exists, so no precision or recall is claimed.
- **Windows, not wallets.** The unit of analysis is the market-time window; the platform does not profile individual accounts.
- **Public data only,** polled at a modest rate. Kafka and Spark were chosen for independent components and room to grow, not for current volume.
- **Assumptions:** team size (4), salaries ($80k–$130k), triage share (50%), time saved (15–35%), vendor spend avoided and penalty odds are our estimates. Vendors don't publish licence prices. Replace them with Meridian's time logs and vendor quotes.

**Sources:** [17 CFR 38.156](https://www.ecfr.gov/current/title-17/chapter-I/part-38/subpart-C/section-38.156) · [Acuiti alert survey](https://thefullfx.com/survey-sees-compliance-alert-fatigue/) · [Acuiti analyst hours](https://financefeeds.com/sell-side-analysts-spend-30h-week-manually-closing-investigating-alerts-says-study/) · [BLS compliance officer pay](https://www.bls.gov/ooh/business-and-financial/compliance-officers.htm) · [BLS employer costs](https://www.bls.gov/news.release/ecec.htm) · [CFTC v. J.P. Morgan](https://www.cftc.gov/PressRoom/PressReleases/8914-24) · [FINRA v. Velocity Clearing](https://www.mofo.com/resources/insights/251008-automated-system-monitoring-failures-lead-to-1-million-finra-fine) · [Maduro case (CNBC)](https://www.cnbc.com/2026/04/23/doj-soldier-polymarket-bets-venezuela-maduro.html)
