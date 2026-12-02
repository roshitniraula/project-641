# Roshit: Phase 2 report log

Append one entry per agent turn, newest at the bottom, then commit it together with that turn's work. The format and rules are in [`../README.md`](../README.md#reporting-after-every-turn-write-a-report-entry-and-commit). The brief is [`../roshit.md`](../roshit.md).

<!-- Example:
### 2026-11-20 14:05 CT · R1 · in progress
- Did: …
- Verified: `command` → key output line
- Files: …
- Next: …
- Contract questions / blockers: none
-->

### 2026-11-28 23:31 CT · R3 · done
- Did: branch `Phase2RoshitR3` from `origin/17NovPhase2Reqs` + `origin/main` (STATUS.md conflict: kept both sides). Rewrote `Assignments/business-requirements.md` as the final one-page BRD (545 words with 3 compact tables; the Phase 1 version had about 1,150):
  - R5 is now Spark MLlib K-means with k chosen per run by the elbow rule (typical k 4–5).
  - Added the 15-minute schedule (R6), the model-run and health views (R7) and restart survival (R8).
  - The stakeholder table now says where each stakeholder interacts in the running system.
  - The ROI table is compacted, with the KPIs (and where they come from) underneath.
  - Kept the framing; the thin-window limitation and the assumptions are stated.
  - YARN/HDFS is future work (update 2026-11-29).
  Added `Assignments/phase-02/deliverables/business-requirements-final.py`, which builds the .docx from the .md (Letter, 1" margins, 11 pt body, 9 pt tables), and the generated `business-requirements-final.docx`. Added the k decision to the STATUS.md Decisions table.
- Verified: `docker compose run --rm --no-deps --entrypoint sh puller -c "pip install --user -q python-docx && python Assignments/phase-02/deliverables/business-requirements-final.py"` → `wrote Assignments/phase-02/deliverables/business-requirements-final.docx`
- Verified: LibreOffice 7 headless (throwaway container, Carlito font = Calibri metrics) `--convert-to pdf` → `pages 1`
- Files: Assignments/business-requirements.md, Assignments/phase-02/deliverables/business-requirements-final.{py,docx}, STATUS.md, Assignments/phase-02/reports/roshit.md
- Next: S5 (Slava) can start from this branch's .docx; A3 (Alvin) should match the stakeholder table.
- Human check: open the .docx in Word and confirm it is one page (the check used LibreOffice with Calibri-metric fonts).
- Human check: the Phase 1 BRD's live copy was a Claude doc (artifact 8Q22VpBfi2vpT84cqtytpG); update or retire it so it doesn't contradict this final version.
- Contract questions / blockers: none

### 2026-12-02 01:32 CT · R3 · done
- Did: applied the teammate review fixes to `Assignments/business-requirements.md`, regenerated the .docx and added a PDF copy:
  - ROI: the net-saving row now names the per-scenario one-time cost behind the payback (`one-time $50k / $40k / $25k → payback`); the figures are unchanged.
  - Done-when checks now match what the system does. R1: "writes a snapshot file (and trades if any); stopped markets are replaced". R6: "a run starts every 15 min and is recorded in `model_runs`" (a quiet run exits 2 and records nothing, so "succeeds" was false). R8 adds "survives a store outage and a reboot".
  - Stakeholders: "Validation page" (was "Review"). Compliance owners set the flag threshold and trade floor in `.env` (`SCORE_THRESHOLD` 2.0, `SCORE_MIN_TRADES` 3).
  - Limits: windows with fewer than 3 trades are scored but not flagged (`--min-trades 3`).
  - Cut to stay on one page:
    - §2 drops ", polled every 30 s," (R1 and the stakeholder table still say it).
    - "saving about $100k a year net" is now "netting about $100k a year".
    - R8 is shorter than the suggested "a store outage doesn't crash the consumer, and the stack comes back after a reboot".
  - Generator changes:
    - Table column widths are now chosen to minimise wrapped lines. Sharing width by longest cell had pushed every "must" cell onto two lines once R8 grew.
    - Headings have 3 pt before them (was 5); tables have a 2 pt gap after them (was 4).
    - Font sizes and margins are unchanged.
- Verified: `docker run --rm --memory 1g --user 1000:1000 -e HOME=/tmp -v "$PWD":/app -w /app --entrypoint sh polymarket-python:dev -c "pip install --user -q python-docx && python Assignments/phase-02/deliverables/business-requirements-final.py"` → `wrote Assignments/phase-02/deliverables/business-requirements-final.docx`
- Verified: `docker run --rm --memory 1g --user 1000:1000 -e HOME=/tmp -v "$PWD/Assignments/phase-02/deliverables":/w -w /w --entrypoint sh brd-libreoffice:tmp -c "soffice -env:UserInstallation=file:///tmp/lo --headless --convert-to pdf --outdir /w business-requirements-final.docx >/dev/null 2>&1; pdfinfo business-requirements-final.pdf | grep Pages"` → `Pages: 1`
  - The last text line ends at 708 pt; the bottom margin is at 720 pt.
  - I checked the rendered page image.
  - Without `-env:UserInstallation`, soffice stops with "User installation could not be completed".
- Verified: `wc -w Assignments/business-requirements.md` → `673` (was 635)
- Files: Assignments/business-requirements.md, Assignments/phase-02/deliverables/business-requirements-final.{py,docx,pdf}, Assignments/phase-02/reports/roshit.md
- Next: push `Phase2RoshitR3` and update its PR. The BRD names `SCORE_THRESHOLD` and `SCORE_MIN_TRADES`, which the scheduler change adds today, so merge after that change.
- Human check: open the .docx in Word and confirm it is one page. The PDF comes from LibreOffice, which has no Consolas, so its code text is set in DejaVu Serif.
- Contract questions / blockers: none
