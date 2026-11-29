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
