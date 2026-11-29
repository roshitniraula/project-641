# Phase 2 — Mission and agent instructions

**Due:** Wednesday, Dec 2, 2026, 6 pm CT, to the D2L Dropbox, with a 10-minute in-class presentation the same day. **Team:** Roshit, Alvin, Slava, Kevin.

This folder is the Phase 2 work order. Each teammate has one brief. Each teammate's AI agent reads it and should be able to finish its task in one run without asking anyone a question. If your agent has to ask, the brief has a gap; report it (see "Reporting") instead of guessing.

## Update 2026-11-29: read this first

This section overrides the rest of this folder (README, CONTRACTS and the four briefs) wherever they differ. Roshit decided it on Nov 28–29, three days before the deadline, after reviewing what's built.

1. **Spark local mode is the ML layer, and Hadoop/YARN is a stretch goal.** Roshit's VM is aarch64 (ARM), and the `bde2020/hadoop-*` images are amd64-only, so YARN there would run under emulation. No teammate has reported a VM with at least 10 GB. **The demo runs on Roshit's VM in Spark local mode.**
   - A2, R2 and S4, and the Hadoop parts of K2, K3 and A3, go ahead only if a teammate posts an Intel/AMD VM with at least 10 GB RAM in the team chat by **Mon Nov 30, 12 pm CT**.
   - Otherwise Hadoop is "future work" in the BRD, the diagram and the debrief.
2. **The model stays MLlib K-means with the elbow rule.** Roshit compared it on Nov 28 with a Gaussian mixture, Isolation Forest and PCA on the October data. K-means was the most stable and is native to MLlib. Windows with only 1–2 trades can score high; that's a documented limitation, not a scoring change.
3. **R1 is built and its PR is open** (branch `Phase2RoshitR1`). It adds `spark-jobs/score_windows_spark.py`, `spark-jobs/common.py`, `spark-jobs/submit.sh`, `docker/spark/Dockerfile` and the `spark-scorer` service. Parity with the pandas scorer passes on two periods. The PR merges after A1.
4. **Report your machine** in the team chat today: the output of `free -g`, `nproc` and `uname -m`.

**Revised schedule.** The gate is still each task's precondition, with the changes below.

| Wave | When | Tasks |
|---|---|---|
| 0 | Sun Nov 29 | A1, S0. Roshit has tested drafts of both; ask him for them, then commit them yourself |
| 1 | Sun Nov 29 – Mon Nov 30 | K1, K2 (with no Hadoop, its HDFS and YARN rows show "⚪ Not running"; that's done), S1, S2, then S3 once R1 has merged |
| 2 | Mon Nov 30 | K3 in local mode, R3, A3, S5 |
| 3 | Tue Dec 1 | K4: deck, demo script, dry run; every member presents |
| Stretch | only with a ≥10 GB Intel/AMD VM | A2, R2, S4, and the Hadoop parts of K2/K3 |
| Submit | Wed Dec 2, 6 pm CT | BRD, diagram, debrief to D2L; present in class |

**Changed preconditions:**

| Task | Before | Now |
|---|---|---|
| R1 PR | open only after A1 is on `main` | open now; merges after A1 |
| R3 | `spark-jobs/score_windows_spark.py` on `origin/main` | the R1 PR is open |
| K3 | `submit.sh` and `docker/hadoop/compose.hadoop.yml` on `main`; demo VM with ≥10 GB | `spark-jobs/submit.sh` on `main`. Run it on your VM or Roshit's in local mode. `e2e_check.py` SKIPs the HDFS step. The runbook has no `COMPOSE_PROFILES=hadoop` or `SPARK_MASTER=yarn` lines unless the stretch goal happens |
| A3 | `compose.hadoop.yml`, `submit.sh`, `schedule_scorer.sh` and `archive_hdfs.py` on `main` | `spark-jobs/submit.sh` on `main`. Draw what is merged, with Spark in local mode, and Hadoop as a dashed "stretch / future work" group |
| S5 | the BRD `.docx` on `main` | the R3 PR is open (read the `.docx` on its branch) |

**Data on Roshit's VM:** until S0 merges, Cassandra trades end at 2026-10-28 23:26 UTC. Wherever a brief says `--end 2026-11-04T00:00 --hours 72`, use `--end 2026-10-22T21:00 --hours 24` (8 markets, 768 windows) or `--end 2026-10-29T00:00 --hours 17` (6 markets, 408 windows).

**Two facts found on Nov 28:**
- **S0:** Data API v2's maximum `limit` is 1000; `limit=1001` returns HTTP 400.
- **S2:** only 3 of the 10 tracked markets still trade, so market rotation matters for a live demo.

Use a capable model for these runs. The briefs were written and cold-read tested with Claude Opus 5.5.

## Step 0: before any task starts

1. **The docs branch must be on GitHub.** This folder lives on the branch `17NovPhase2Reqs`, which is docs only and is never merged on its own. Every task branch starts from it (see "Branches and PRs" below). Check:
   ```
   git fetch origin && git rev-parse --verify -q origin/17NovPhase2Reqs >/dev/null && echo READY || echo BLOCKED
   ```
   If this prints BLOCKED, stop and tell your human that Roshit still has to push `17NovPhase2Reqs`.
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
| Roshit | ML layer (Spark MLlib), final BRD; reviews teammates' PRs | [`roshit.md`](roshit.md) | R1, R2, R3 |
| Alvin | Storage: `model_runs` table, Hadoop profile, final diagram | [`alvin.md`](alvin.md) | A1, A2, A3 |
| Slava | Trades API v2, streaming hardening, market rotation, scheduler, HDFS archive, debrief | [`slava.md`](slava.md) | S0, S1, S2, S3, S4, S5 |
| Kevin | Dashboard, end-to-end check, demo runbook, presentation lead | [`kevin.md`](kevin.md) | K1, K2, K3, K4 |

## Order of work (waves)

The waves are the schedule. **The gate is each task's precondition command** (each brief lists it): if it passes, you may start, even if the wave's date hasn't come yet. Tasks in the same wave don't depend on each other.

| Wave | Dates | Tasks | Gate to the next wave |
|---|---|---|---|
| 0 | Nov 19–21 | Step 0 (`17NovPhase2Reqs` pushed), A1 (`model_runs` table), S0 (trades API v2) | A1 and S0 merged |
| 1 | Nov 20–24 | R1, A2, S1, S2, K1, K2 | R1 and A2 merged |
| 2 | Nov 24–27 | R2, S3, S4, K3 | Full pipeline runs on YARN on the demo VM |
| 3 | Nov 27–Dec 1 | R3, A3, S5, K4 | Dry run of the presentation, Dec 1 |
| Submit | Dec 2, 6 pm CT | Upload the BRD, diagram and debrief; present | — |

Every task is its own PR into `main`, opened as soon as its acceptance passes, never batched: the next task's precondition (often someone else's) waits for that merge. Wave 1 is six PRs.

## What your agent reads, in this order

1. [`AGENTS.md`](../../AGENTS.md): repo rules and the framing.
2. This README.
3. [`CONTRACTS.md`](CONTRACTS.md): the fixed names, ports, paths, tables and limits that every task builds against.
4. Your brief: `roshit.md`, `alvin.md`, `slava.md` or `kevin.md`.
5. The README of each folder your task touches, and [`STATUS.md`](../../STATUS.md).

## Rules for every agent

1. **Stay in scope.** Edit only the files your brief allows. Never edit `docs/course/*` or `docs/proposal/*`.
2. **Don't change a contract.** If `CONTRACTS.md` looks wrong or missing something, write it under "Contract questions" in your report, mark the task `blocked` if you can't continue, and stop. Roshit updates the contract.
3. **One branch per task**, named `Phase2<Name><Task>` as in your brief (for example `Phase2AlvinA1`), created with the recipe in "Branches and PRs" below. Never reuse one task's branch for the next task.
4. **Never merge into `main` yourself.** Push your branch and open a PR into `main`. Roshit reviews and merges teammates' PRs; any one teammate reviews and approves Roshit's (see "Reviews").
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

## Branches and PRs

`17NovPhase2Reqs` is the docs branch: these briefs, the contracts and the report logs. It changes no code and is never merged on its own; the docs reach `main` with the first task PR that merges. Task dependencies still go through `main`: a precondition is always checked on `origin/main`.

**Create a task branch** (only after its precondition passes):
```
git fetch origin
git checkout -b Phase2AlvinA1 origin/17NovPhase2Reqs     # your branch name from the brief
git merge --no-edit origin/main                           # pull in every task merged so far
git push -u origin Phase2AlvinA1
```

**Before opening the PR, and whenever Roshit announces a contract change,** bring the branch up to date with both:
```
git fetch origin
git merge --no-edit origin/17NovPhase2Reqs               # latest briefs and contracts
git merge --no-edit origin/main                           # latest merged tasks
```
Use merge, not rebase, so pushed branches are never rewritten. On a conflict:
- `docker-compose.yml`, `.env.example`: keep both sides, except never add a variable that's already present (CONTRACTS §1).
- `Assignments/phase-02/reports/<name>.md`, `STATUS.md` Log: keep both sides' entries, in time order. Your own earlier task may not be merged yet, so your log can conflict with itself; that's expected.
- Anything else: stop and ask your human.

**Open the PR into `main`** with the title from your brief:
```
gh pr create --base main --head Phase2AlvinA1 --title "sql: model_runs table and migrate job (A1)" --body "<what changed; link to your report entry with the acceptance results>"
```
- The first task PR to merge also carries this docs folder. Reviewers of that PR can skip `Assignments/phase-02/`; it was reviewed on `17NovPhase2Reqs`.
- Review fixes go on the same branch: commit, push, and the PR updates itself.
- After the PR merges, start your next task from the recipe above; don't continue on the merged branch.

**Contract changes:** only Roshit edits `CONTRACTS.md` and the briefs, on `17NovPhase2Reqs`. He pushes, posts in the team chat, and every open task branch merges `origin/17NovPhase2Reqs` again.

## Reviews

- Roshit reviews and merges every teammate's PR.
- Roshit's own PRs (R1, R2, R3) need an approving review from any one teammate, whoever is free first, before Roshit merges them. Request it with `gh pr edit <n> --add-reviewer <login>` (`Herve321`, `viacheslav-sotov`, `kevinonomah`) and post in the team chat.
- A reviewer runs at least one acceptance command from the brief, or reads the report entry's pasted output, before approving.

## Known risks, flagged for their owners

Not fixed in the briefs on purpose. Each owner decides; the briefs point back here.

| Risk | Who it affects | What to watch |
|---|---|---|
| ~~No demo VM named yet.~~ **Settled 2026-11-29:** Roshit's VM, Spark local mode; YARN is a stretch goal (see "Update 2026-11-29") | Roshit, R2, K3, K4 | If a ≥10 GB Intel/AMD VM appears by Nov 30 noon CT, it hosts the stretch YARN demo |
| **The final BRD may not fit one page.** The Phase 1 BRD is about 1,150 words with 3 tables; R3 adds requirements and targets about 550 words plus one table | Roshit (R3), Slava (S5 waits on the .docx) | Decide early what to cut (§2 detail, sources, KPIs into the ROI table) so S5 isn't held up |
| **The slide deck is optional in K4.** The Final Presentation row is 20 points | Kevin (K4), every presenter | Agree who builds the slides and by when; the outline alone isn't a deck |
| **No executive KPI view.** The BRD promises the CRO and CFO monthly KPIs (flags reviewed within 24 h, triage hours, cost); the dashboard only counts reviewed windows | Kevin (K1/K2), Alvin (A3 draws the CRO/CFO interaction), Roshit (R3) | Either show a small KPI view, or have the BRD and diagram say the KPIs are reported from the review data, so the Stakeholder Support row isn't over-claimed |
| **`STATUS.md` Next up lists only A1 in wave 0.** S0 is also wave 0, and the most urgent | Slava (S0), Roshit | Treat S0 as wave 0 regardless |
| **Uneven load.** Slava has 6 tasks; the others have 3–4. Peer review grades equal contribution | Everyone | Rebalance (for example S5) if Slava falls behind |
| **Phase 1 question-storm notes not located** | Kevin (K4 Q&A), Roshit (open item) | K4's Q&A prep builds on them |

## Open items

| Item | Owner | Needed by |
|---|---|---|
| ~~Name the demo VM~~ Done 2026-11-29: Roshit's VM, local mode (`STATUS.md` Decisions) | Roshit | — |
| Confirm what was submitted for Phase 1 on Oct 28 (BRD, diagram, pitch, question-storm notes) | Roshit | Nov 21 |
| Optional: delete merged branches and the old lab containers on each VM | Kevin | Any time |
