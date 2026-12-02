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

### 2026-12-02 01:36 CT · S5 review fixes · done
- Did: with the deadline today, Roshit applied Kevin's review corrections to Slava's debrief (`Assignments/phase-02/deliverables/debrief.md`) and regenerated `debrief.docx`:
  - Scope: keep the Oct 22 plan (Spark local mode, Hadoop optional) instead of putting YARN back into the demo on Nov 19 and dropping it again on Nov 29. The old text contradicted the team's own Decisions.
  - Parity: the MLlib port matched the pandas features to 1.4e-13, and 17–20 of the top 20 flags. Matching the features is not the same as matching the flags.
  - Late Spark: the MLlib scorer was ready only on Nov 28; until then a pandas stand-in did the scoring.
  - External drift:
    - v1 was retired on Nov 5 and caught on Nov 22.
    - The v2 fix restored live trades on Nov 30.
    - The consumer crash-looped whenever a store was down.
  - Merges happened on the eve of the Oct 28 deadline, not on Oct 28.
  - The debrief does not mention 1–2-trade windows, so no `--min-trades` note was added.
  - To stay within 300 words:
    - Shorter wording in the ingestion, Python image, Phase 1 crunch and VM-limits bullets.
    - Dropped "so a retired endpoint shows up in a day, not weeks" (the drift bullet now gives the Nov 5 → Nov 22 gap).
    - Dropped "that close within hours" (repeats "same-day games").
  - Skipped the optional "went well" clause about scheduled Spark scoring and the dashboard pages, because it would push the debrief past 300 words.
- Verified: `docker run --rm --memory 1g --user 1000:1000 -e HOME=/tmp -v "$PWD":/app -w /app --entrypoint sh polymarket-python:dev -c "pip install --user -q python-docx && python Assignments/phase-02/deliverables/debrief.py"` → `wrote Assignments/phase-02/deliverables/debrief.docx`
- Verified: `wc -w Assignments/phase-02/deliverables/debrief.md` → `300` (was 298)
- Verified: LibreOffice headless (`brd-libreoffice:tmp`, Carlito = Calibri metrics) `soffice --convert-to pdf debrief.docx; pdfinfo debrief.pdf` → `Pages: 1`
  - The text ends at 430 pt of the 792 pt page, about half a page (it ended at 444 pt before).
  - The PDF was written to a scratch folder, not the repo.
- Files: Assignments/phase-02/deliverables/debrief.{md,docx}, Assignments/phase-02/reports/roshit.md
- Next: push `Phase2SlavaS5` and update PR #23; Slava and Kevin confirm the wording.
- Human check: the Dec 2 Decisions row on `main` gives 19/20 top-20 overlap after `--min-trades 3`; the parity line keeps Kevin's "17–20 of the top 20", which was measured before that change.
- Contract questions / blockers: none
