# Q&A prep (final presentation)

Two-line answers; the owner answers, and Roshit hands questions over. **The Phase 1 question-storm notes have not been found** (not in the repo, the Phase 1 Drive folder or the Phase 1 deck). These questions come from the brief's examples, the BRD, the debrief and what came up while building. If anyone has the question-storm notes, add the class's real questions here.

Framing in every answer: a flag is *statistically unusual, worth a closer look*. No "fraud", "manipulation", "detects", "precision" or "recall".

| # | Question | Owner | Answer |
|---|---|---|---|
| 1 | **Why Kafka at this volume?** | Slava | It decouples collection from storage: if Cassandra or MySQL is down, records wait in Kafka and nothing is lost, and the consumer catches up. It's also the scale path: a real exchange's order flow is thousands of messages a second, and the same topics, keyed by market, partition across consumers. |
| 2 | **Why K-means?** | Roshit | We have no labelled examples, so it has to be unsupervised. On Nov 28 we compared it with a Gaussian mixture, Isolation Forest and PCA on October data; K-means was the most stable and is native to Spark MLlib. The distance from a window to its cluster centre is an explainable score. |
| 3 | **How do you validate without labels?** | Kevin | We don't claim accuracy. We check three things: analysts mark flags plausible or false positive (the Validation page's reviewer agreement rate), a known-news check (did we flag the window when the news broke?), and every flag ties back to its raw trades. The Spark job's features also match the pandas prototype to 1.4e-13. |
| 4 | **What does a flag mean for an analyst?** | Kevin | "Look here first." It ranks 15-minute windows so the analyst starts with the most unusual ones, with the evidence beside it: feature percentiles, raw trades and the market's rules. The analyst decides; the platform never concludes anything about intent. |
| 5 | **Why is Hadoop opt-in / where's YARN?** | Alvin | Our VMs have 7 GB and Kafka, Cassandra, MySQL and Spark already use most of it. The demo VM is ARM, and the Hadoop images are amd64 only. So Spark runs in local mode, which is the same MLlib code, and HDFS + YARN is a Compose profile we list as future work. |
| 6 | **What happens when Cassandra goes down?** | Slava | The consumer waits and retries with backoff (up to 60 s between tries) instead of crash-looping, and Kafka holds the messages, so nothing is lost. The dashboard's health page turns that stage red, and the raw-trade trace says Cassandra is unreachable instead of crashing. |
| 7 | **Why 15-minute windows?** | Roshit | Long enough to hold a meaningful number of trades in a quiet market, and short enough to localise a burst. The analysis unit is the market-window, not a single trade or wallet, so the score compares a market against its own normal pattern. |
| 8 | **Your top flag has only 2 trades. Isn't that noise?** | Roshit | It can be, and it's a documented limitation: one or two large trades in a quiet market score high. That's why it's a ranked queue for humans, and a minimum-activity filter is a candidate for the next version. |
| 9 | **How do you choose k, and the 2.0 threshold?** | Roshit | k is re-chosen every run by the elbow rule (where the cost curve bends, usually 4–5), and each run records its k and costs in `model_runs`. The 2.0 threshold, and the floor of 3 trades before a window can be flagged, are policy settings owned by compliance (`SCORE_THRESHOLD`, `SCORE_MIN_TRADES` in `.env`), not model outputs. |
| 10 | **Where is the unstructured data?** | Alvin | The market rules text: free-form resolution rules from Polymarket, stored in MySQL `markets.rules_text` and shown beside every flag in the drill-down. The raw trade JSON is also kept as text in Cassandra. |
| 11 | **Is this real exchange data?** | Roshit | Public Polymarket data stands in for our exchange's order flow: real trades, real markets, polled every 30 s. The exchange, the team and the cost figures are a fictitious business case. |
| 12 | **What broke along the way?** | Slava | Polymarket retired the trades API (v1) on Nov 5. Because we write files before Kafka, the fix was moving to v2 and backfilling 24 hours, not rebuilding. We'd now smoke-test the live APIs daily. |

## Hand-over rule

If the asker names a component, its owner answers: ingestion and streaming → Slava; storage and diagram → Alvin; ML and business case → Roshit; dashboard, demo and end-to-end → Kevin. If nobody owns it, Roshit answers.
