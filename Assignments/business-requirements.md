# Business Requirements — Polymarket Market Surveillance Platform

CIS 641 · Fall 2026 · Phase 1 draft · Team: Slava, Alvin, Roshit, Kevin

## 1. Use case

Polymarket runs many public prediction markets that trade around the clock. Today, anyone who wants to spot unusual trading has to watch individual markets by hand.

This platform collects live Polymarket data and groups each market's trades into 15-minute windows. It scores every window against that market's own normal behaviour and lists the most statistically unusual windows on a dashboard for human review.

A flag means "worth a closer look," not proof of manipulation.

## 2. Stakeholders

| Stakeholder | How they interact with the platform | What they need |
|---|---|---|
| Polymarket (upstream) | Its public APIs, which we poll: Gamma (markets, rules text), CLOB (order books), Data API (trades) | A modest, read-only request rate; only public data is used |
| Researchers and journalists (downstream) | The dashboard | Flagged windows ranked by score, with the evidence behind each flag |
| Traders (downstream) | The dashboard | Which markets are behaving unusually right now |
| Project team (operators) | Docker Compose, batch job runs, logs | A reproducible stack and jobs that can be re-run |

## 3. Requirements

| ID | The platform must | Why | Done when |
|---|---|---|---|
| R1 | Every 30 s, collect order-book snapshots, new trades and market metadata for a fixed set of markets (10 in the prototype), writing each cycle to a complete file | One consistent feed that can be replayed. Failures are recorded, never filled in. | Each cycle produces a complete file. Failed requests appear as invalid records. |
| R2 | Publish every collected record to Kafka, keyed by market | Separates collection from storage, so nothing is lost if storage is briefly down | A published record can be read back from the topic |
| R3 | Store raw trades in Cassandra, partitioned by market and ordered by time | Fast reads of one market's recent history | A market's trades for a time range come back in one query |
| R4 | Keep market metadata, rules text and flagged results in MySQL | Joins and lookups for the dashboard | The dashboard query returns each flag joined to its market |
| R5 | Run a periodic Spark MLlib job on Hadoop YARN: build per-market 15-minute windows, compute features, cluster them with K-means, and flag windows far from typical behaviour. Archive raw files in HDFS. | Finds unusual combinations of activity without labelled data | A run writes flagged windows with their score and features |
| R6 | Show flagged windows ranked by score, with their features and the market's rules text | Reviewers can see why a window was flagged | Any flagged window can be traced back to its raw records |
| R7 | Run every service in Docker on Ubuntu from one Compose file, with credentials kept in environment settings | Every teammate gets the same stack | `docker compose up` on a fresh VM reaches healthy services |

**Window features (R5):** trade count, volume, price volatility, largest single trade as a share of volume, unique wallets, and volume compared with the market's own baseline.

## 4. Data

- **Structured:** market metadata, order-book snapshots, flagged results
- **Structured NoSQL:** raw trade event log (Cassandra)
- **Unstructured:** market rules and resolution text (free text, no fixed schema)

## 5. Constraints and out of scope

- The unit of analysis is the market-time window. The platform does not score or profile individual wallets.
- No labelled data exists, so validation is manual. We spot-check the top flags and confirm that a known news-driven price swing gets flagged. No precision or recall figures are claimed.
- Only public data is used, polled at a modest rate. Volume is small: Kafka and Spark were chosen for independent components and room to grow, not for current scale.

## 6. Open decisions

- How the Python and Hadoop services are split into containers
- Where order-book snapshots are stored and how they are used
- The final number of clusters, chosen by the elbow method on real data (4–6 expected)
