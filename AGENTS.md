# AGENTS.md

Guidance for AI coding agents working in this repository. Read this before touching any file.

**Phase 2 (due Dec 2, 2026):** if you were given a Phase 2 task (R1–R3, A1–A3, S1–S5, K1–K4), start at [`Assignments/phase-02/README.md`](Assignments/phase-02/README.md), then read [`CONTRACTS.md`](Assignments/phase-02/CONTRACTS.md) and your teammate's brief. Those rules add to the ones below: report and commit after every turn.

## What this repo is

A CIS 641 (Big Data Platform) team project: a surveillance dashboard that flags statistically unusual trading windows on Polymarket. Full context lives in [`README.md`](README.md) — read that first for the architecture and current status. This file is about how to navigate and act in the repo, not what the project does.

**Non-negotiable framing:** the system flags *statistically unusual* activity, never "fraud" or "manipulation." There's no ground-truth labeled dataset. If you write copy, docstrings, commit messages, or dashboard text that implies detection of actual manipulation, you're introducing a factual claim the team can't defend — rephrase to "flagged for review" / "statistically anomalous."

## Repo map

```
.
├── README.md              # project overview, architecture, getting started — read first
├── AGENTS.md               # this file
├── docker-compose.yml      # shared local dev stack: Kafka, Cassandra, MySQL
├── .env.example             # copy to .env before running docker-compose
├── ingestion/              # Kafka producer (Slava) — polls Gamma API
├── streaming/              # Kafka consumer (Slava) — writes to Cassandra
├── spark-jobs/             # Spark batch job (Roshit) — features, K-means, anomaly scoring
├── dashboard/              # UI + integration testing (Kevin) — reads flagged_windows
├── sql/                    # schema (Alvin) — MySQL .sql (auto-run) + Cassandra .cql
└── docs/
    ├── course/             # assignment brief + grading rubrics (read-only reference, don't edit)
    └── proposal/           # team's architecture draft + build plan (source of truth for design decisions)
```

Each of the five code folders (`ingestion/`, `streaming/`, `spark-jobs/`, `dashboard/`, `sql/`) has its own `README.md` with: owner, current status, scope for this phase, and a command to locally verify your change works. **Read that folder's README before writing code in it.**

## Where a task belongs

| If the task involves... | Work in... |
|---|---|
| Polling the Gamma API, publishing to Kafka | `ingestion/` |
| Consuming from Kafka, writing to Cassandra | `streaming/` |
| Feature engineering, K-means, anomaly scoring | `spark-jobs/` |
| MySQL/Cassandra table definitions | `sql/` |
| The UI, or wiring pieces together end-to-end | `dashboard/` |
| Container/service config | `docker-compose.yml` (root) |
| Design rationale questions ("why Kafka", "why K-means") | `docs/proposal/architecture-draft.pdf` — read, don't re-derive |

If a task spans multiple folders, treat it as multiple PRs scoped to one folder each — see Git workflow below. Don't restructure another owner's folder without being asked; if you think it's necessary, say so and explain why rather than doing it silently.

## Conventions

- **Data flow is one-directional:** API → Kafka → Cassandra → Spark → MySQL → Dashboard. Don't add a component that reads from a downstream stage and writes to an upstream one.
- **Unit of anomaly analysis is the market-time-window**, not individual trades or wallets. If you're adding a feature to the Spark job, it should be computable per (market, window), not per-trade.
- **Credentials never get hardcoded.** MySQL credentials come from `.env` (see `.env.example`) via `${VAR:-default}` in `docker-compose.yml`. Never commit a real `.env`.
- **`.sql` files in `sql/` auto-run** against the MySQL container on first init (mounted at `/docker-entrypoint-initdb.d`). Adding a new table means adding a new `.sql` file there, not editing application code to `CREATE TABLE` at runtime.
- **No ground-truth validation exists.** Don't write code or docs that compute precision/recall against labeled manipulation cases — that dataset doesn't exist. Validation is spot-check / face-validity only (see `spark-jobs/README.md`).

## Before you change code

1. Read the root `README.md`, `STATUS.md`, and the target folder's `README.md`.
2. Check `docs/proposal/architecture-draft.pdf` §8 ("Open Decisions") — several design points (final k for K-means, REST vs WebSocket ingestion, category-field handling) are explicitly marked OPEN and not yet decided by the team. Don't silently resolve an OPEN item; flag it instead.
3. Check whether `docker-compose.yml` needs a new service or env var for what you're building, rather than assuming out-of-band infrastructure.

## Workflow rules (strict)

Full text in the README's "Workflow rules". In short:

1. **One branch per ticket item**, branched from the latest `main`. **Phase 2 exception:** task branches are named `Phase2<Name><Task>` and start from `17NovPhase2Reqs`; see [`Assignments/phase-02/README.md`](Assignments/phase-02/README.md#branches-and-prs).
2. **Update [`STATUS.md`](STATUS.md)**: append a Log row when you check out a new branch, when you open its PR, and when it merges. Add a Decisions row for every design decision you make or that the team settles. Never rewrite earlier rows.
3. **Never merge into `main` yourself.** Roshit reviews every PR before it merges; a teammate approves Roshit's own PRs.
4. **No AI attribution** in commit messages or PR descriptions (no "Co-Authored-By: …" or "Generated with …" lines).

## Git workflow

- `main` is protected — no direct pushes, PRs only.
- Branch naming: `<area>/<short-description>`, matching the folder you're working in (e.g. `spark/feature-engineering`, `dashboard/flagged-table-view`). Phase 2 tasks use `Phase2<Name><Task>` instead (e.g. `Phase2AlvinA1`).
- Scope one PR to one folder/owner area where possible — this keeps reviews fast and avoids cross-owner merge conflicts.
- Don't commit `.env`, `__pycache__/`, `spark-warehouse/`, or other entries in `.gitignore`.
- Verify locally against `docker-compose up -d` before opening a PR — each folder README has the exact command to confirm your piece works.

## Files agents should not edit

- `docs/course/*` — these are the instructor-provided assignment brief and rubrics, not project artifacts. Read for grading requirements; don't modify.
- `docs/proposal/*` — these are Word/PDF source documents (binary), not meant to be edited by agents. If a design decision described there needs to change, raise it in a PR description or a new markdown note instead of trying to edit the binary file.
