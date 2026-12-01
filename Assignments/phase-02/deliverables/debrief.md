# Project debrief: Market Surveillance Triage Platform

CIS 641 · Fall 2026 · Phase 2

## What went well

- **File-based ingestion:** the puller writes JSONL files that a loader publishes to Kafka, so data can be replayed or backfilled without duplicates; a 24-hour backfill refilled Cassandra after the trades API changed.
- **One Python image** runs the puller, loader, consumer, dashboard and scorer as separate Compose services.
- **Stack-ordered merges:** six pull requests merged in dependency order on Oct 28; the live pipeline turned 18.5k trades into 15 flagged windows.
- **Written contracts** let Phase 2 tasks run in parallel; the Spark MLlib port matched the pandas reference to 1.4e-13.

## What could have gone better

- **Phase 1 integration crunch:** the schema and Kafka work was approved as-is on Oct 22 and needed fixes until the Oct 28 deadline.
- **VM limits:** 7 GB VMs with no swap forced memory caps, and the ARM demo VM cannot run the amd64 Hadoop images, so YARN and HDFS became future work.
- **External drift:** Data API v1 was retired on Nov 5, so no new trades arrived until the v2 fix on Nov 30; 7 of 10 tracked markets stopped trading; the consumer crash-looped when Cassandra started late.
- **Late Spark:** a pandas stand-in scored windows until Nov 28.

## If we started over, what we'd do differently

- **Scope:** plan Spark local mode from day one, with Hadoop optional, instead of settling it three days before the deadline.
- **Technology:** check every VM's RAM and CPU architecture before choosing images, and smoke-test the live APIs daily so a retired endpoint shows up in a day, not weeks.
- **Topic:** track markets that stay open for months; ranking by 24-hour volume picks same-day games that close within hours.
