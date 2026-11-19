# Phase 2 — Mission and agent instructions

**Due:** Wednesday, Dec 2, 2026, 6 pm CT, to the D2L Dropbox, with a 10-minute in-class presentation the same day. **Team:** Roshit, Alvin, Slava, Kevin.

This folder is the Phase 2 work order. Each teammate has one brief. Each teammate's AI agent reads it and should be able to finish its task in one run without asking anyone a question. If your agent has to ask, the brief has a gap; report it (see "Reporting") instead of guessing.

Use a capable model for these runs. The briefs were written and cold-read tested with Claude Opus 5.5.

## Step 0: before any task starts

1. **This folder must be on `main`.** Every task branches from `origin/main`, so the briefs, contracts and report logs have to be there first. Check:
   ```
   git fetch origin && test -n "$(git ls-tree --name-only origin/main Assignments/phase-02/CONTRACTS.md)" && echo READY || echo BLOCKED
   ```
   If this prints BLOCKED, stop and tell your human that Roshit still has to push and merge `17NovPhase2Reqs`.
2. **Run as yourself, on your own VM.** Commits and PRs must be credited to the teammate who owns the task, because peer review counts it. Check that `git config user.email` and `gh auth status` show *your* account. If they show someone else's, stop and tell your human.
3. **Start the stack** if it's down: `docker compose up -d`, then `docker compose ps`. On Roshit's VM it had been stopped for 3 weeks.

## The problem we are solving

We have a working pipeline: Polymarket APIs → puller files → Kafka → Cassandra and MySQL → a K-means scorer → a Streamlit dashboard. It flags 15-minute market windows whose trading is statistically unusual, so a surveillance analyst can review the riskiest windows first.

**Trade collection is broken:** Polymarket retired Data API v1 on Nov 5, 2026, and every trades request since returns HTTP 410. Snapshots and markets still flow, but no new trades do, and the scorer has nothing to score. Task S0 fixes this first.

The machine-learning stage is a **pandas/numpy prototype**, but the course brief requires *"a machine learning component (Apache Spark – MLlib)"*. Nothing runs on a schedule. There's no Hadoop, which the professor asked for. Phase 2 closes those gaps without breaking what works:

1. **ML layer:** the same window scoring as a PySpark MLlib K-means job. It runs on YARN (Hadoop) on the demo VM and in Spark local mode on everyone else's 7 GB VM, so every machine has the ML layer.
2. **Hadoop:** HDFS and YARN, as an opt-in Compose profile (`hadoop`). HDFS holds the raw-file archive, window features and saved models. YARN runs the Spark job.
3. **Scheduling and hardening:** the Spark job runs on a schedule. The consumer survives a store restart, and the puller replaces markets that stop trading.
4. **Interfaces:** the dashboard shows the model's runs (elbow curve, chosen k, cluster shares) and the health of every stage, including HDFS, YARN and Kafka consumer lag.
5. **Paperwork:** final business requirements, final architecture diagram, presentation and debrief.

**Framing, non-negotiable:** a flag means "statistically unusual, worth a closer look." It never means fraud or manipulation. There's no labelled data, so we claim no precision or recall.

## How grading maps to the work

Rubric: [`docs/course/rubric-phase2.docx`](../../docs/course/rubric-phase2.docx), 5 rows × 20 points. Brief: [`docs/course/project-summary.docx`](../../docs/course/project-summary.docx). Peer review (50 points) is separate: every member must be able to explain their own component and the whole flow.

| Rubric row (20 pts each) | What earns it | Tasks |
|---|---|---|
| Business Requirements | Final 1-page Word BRD, actionable, with "Done when" checks | R3 |
| Architecture Design | Final diagram: every container, inputs/outputs, data types, stakeholders | A3 |
| Final Presentation | 10 min: capabilities demoed live, value story, every member speaks | K4 (everyone presents) |
| Platform Complexity | MySQL + Cassandra, structured + unstructured data, Kafka, **Spark MLlib** | R1, R2, A1, A2, S0–S4 |
| Stakeholder Support | Upstream/downstream stakeholders visible in the BRD, diagram and dashboard | R3, A3, K1, K2 |
| (Brief) Project debrief, ½ page | What went well, what could have gone better, what we'd change | S5 |

## Who does what

| Teammate | Area | Brief | Tasks |
|---|---|---|---|
| Roshit | ML layer (Spark MLlib), final BRD; reviews every PR | [`roshit.md`](roshit.md) | R1, R2, R3 |
| Alvin | Storage: `model_runs` table, Hadoop profile, final diagram | [`alvin.md`](alvin.md) | A1, A2, A3 |
| Slava | Trades API v2, streaming hardening, market rotation, scheduler, HDFS archive, debrief | [`slava.md`](slava.md) | S0, S1, S2, S3, S4, S5 |
| Kevin | Dashboard, end-to-end check, demo runbook, presentation lead | [`kevin.md`](kevin.md) | K1, K2, K3, K4 |

## Order of work (waves)

The waves are the schedule. **The gate is each task's precondition command** (each brief lists it): if it passes, you may start, even if the wave's date hasn't come yet. Tasks in the same wave don't depend on each other.

| Wave | Dates | Tasks | Gate to the next wave |
|---|---|---|---|
| 0 | Nov 19–21 | Step 0 (this folder merged), A1 (`model_runs` table), S0 (trades API v2) | A1 and S0 merged |
| 1 | Nov 20–24 | R1, A2, S1, S2, K1, K2 | R1 and A2 merged |
| 2 | Nov 24–27 | R2, S3, S4, K3 | Full pipeline runs on YARN on the demo VM |
| 3 | Nov 27–Dec 1 | R3, A3, S5, K4 | Dry run of the presentation, Dec 1 |
| Submit | Dec 2, 6 pm CT | Upload the BRD, diagram and debrief; present | — |

Roshit reviews and merges. Wave 1 is six PRs, so open each one as soon as its acceptance passes instead of batching.

## What your agent reads, in this order

1. [`AGENTS.md`](../../AGENTS.md): repo rules and the framing.
2. This README.
3. [`CONTRACTS.md`](CONTRACTS.md): the fixed names, ports, paths, tables and limits that every task builds against.
4. Your brief: `roshit.md`, `alvin.md`, `slava.md` or `kevin.md`.
5. The README of each folder your task touches, and [`STATUS.md`](../../STATUS.md).

## Rules for every agent

1. **Stay in scope.** Edit only the files your brief allows. Never edit `docs/course/*` or `docs/proposal/*`.
2. **Don't change a contract.** If `CONTRACTS.md` looks wrong or missing something, write it under "Contract questions" in your report, mark the task `blocked` if you can't continue, and stop. Roshit updates the contract.
3. **One branch per task**, using the branch name in your brief, created from the latest `origin/main`. Rebase on `origin/main` before opening the PR.
4. **Never merge into `main`.** Push your branch, open a PR, and Roshit reviews it.
5. **No AI attribution** in commits or PRs: no `Co-Authored-By`, no "Generated with" lines.
6. **Verify before claiming.** Every "done" needs the acceptance commands' real output in your report. If a check fails, say so and paste the failure.
7. **Leave shared state alone.** Don't run `docker compose down -v` or delete volumes, `data/` or other people's branches.
8. **Run Python in the containers, not on the host.** The VMs have only `python3` on the host (Roshit's is 3.14, with no pandas, pytest or streamlit). Wherever a brief says `python …` for repo code, run it as `docker compose run --rm --no-deps --entrypoint python <service> …`, using `puller`, `scorer` or `dashboard` (Python 3.11, with every requirement installed). A few lines say `python3` on purpose: those need only the standard library.
9. **Steps only a human can do** (a browser check, a message in the team chat, a Visio export, rehearsing) go in your report as a line starting `Human check:`. They don't block `done`.
10. **Adding environment variables to a Compose service:** read CONTRACTS §1 "Environment" first. A service-level `environment:` block silently replaces the shared settings.

## Reporting: after every turn, write a report entry and commit

Each teammate has a log in [`reports/`](reports/). **At the end of every agent turn** (each time the agent finishes a step and hands back), append one entry to your log and commit it with the work from that turn. A turn with no code change still gets an entry and a commit.

Entry format (newest at the bottom, times in CT):

```
### 2026-11-20 14:05 CT · R1 · in progress
- Did: what changed this turn, in one or two lines
- Verified: `exact command` → the key line of its output
- Files: paths touched
- Next: the next step
- Contract questions / blockers: none
```

Status is one of `in progress`, `done` or `blocked`. A `done` entry lists every acceptance command from the brief with its result. Get the CT time with `TZ=America/Chicago date '+%Y-%m-%d %H:%M'`; the VMs' clocks are UTC.

**If a precondition fails before you've created your branch,** don't create the branch and don't commit anything. Tell your human `BLOCKED: <task> waits for <path> on origin/main`, and stop. The first entry in your log is written on your task branch.

Commit right after writing the entry:

```
git add <the files you touched> Assignments/phase-02/reports/<name>.md
git commit -m "<area>: <task-id> <what this turn did>"     # e.g. "spark: R1 port window features to Spark"
```

- Commit only the files you touched. Never use `git add -A` on a tree with `.env` or `data/` changes.
- Push the branch when the task's acceptance passes, then open the PR, using the PR title from your brief. Also push at the end of each working session, so the team can see progress.
- Also add a row to the Log table in `STATUS.md` when you create the branch, when you open its PR and when it merges (the existing workflow rule).

## Open items

| Item | Owner | Needed by |
|---|---|---|
| Name the demo VM (a teammate's VM with at least 10 GB RAM) and record it in `STATUS.md` | Roshit | Nov 24 (wave 2) |
| Confirm what was submitted for Phase 1 on Oct 28 (BRD, diagram, pitch, question-storm notes) | Roshit | Nov 21 |
| Optional: delete merged branches and the old lab containers on each VM | Kevin | Any time |
