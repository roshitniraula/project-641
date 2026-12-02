# Project debrief: Market Surveillance Triage Platform

CIS 641 · Fall 2026 · Phase 2

## What went well

- **File-based ingestion:** the puller's JSONL files replay into Kafka without duplicates; a 24-hour backfill refilled Cassandra after the API change.
- **One Python image** runs the puller, loader, consumer, dashboard and scorer as Compose services.
- **Stack-ordered merges:** six pull requests merged in dependency order on the eve of the Oct 28 deadline; the live pipeline turned 18.5k trades into 15 flagged windows.
- **Written contracts** let Phase 2 tasks run in parallel; the Spark MLlib port matched the pandas features to 1.4e-13, and 17–20 of the top 20 flags.

## What could have gone better

- **Phase 1 integration crunch:** schema and Kafka work approved as-is on Oct 22 needed fixes until the deadline.
- **VM limits:** swapless 7 GB VMs forced memory caps; the ARM demo VM cannot run amd64 Hadoop images, so YARN/HDFS became future work.
- **External drift:** Data API v1 was retired on Nov 5 and we only caught it on Nov 22; the v2 fix restored live trades on Nov 30, so the demo runs on fresh trades. 7 of 10 tracked markets stopped trading; the consumer crash-looped whenever a store was down.
- **Late Spark:** the MLlib scorer was ready only on Nov 28; until then a pandas stand-in did the scoring.

## If we started over, what we'd do differently

- **Scope:** keep the Oct 22 plan (Spark local mode, Hadoop optional) instead of putting YARN back into the demo on Nov 19 and dropping it again on Nov 29.
- **Technology:** check every VM's RAM and CPU architecture before choosing images, and smoke-test the live APIs daily.
- **Topic:** track markets open for months; ranking by 24-hour volume picks same-day games.
