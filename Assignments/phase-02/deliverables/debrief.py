#!/usr/bin/env python3
"""Build debrief.docx from debrief.md (Letter, 1" margins, 10 pt Calibri, about half a page).

    docker compose run --rm --no-deps --entrypoint sh puller -c \
        "pip install --user -q python-docx && python Assignments/phase-02/deliverables/debrief.py"
"""

import re
from pathlib import Path

from docx import Document
from docx.shared import Inches, Pt, RGBColor

HERE = Path(__file__).resolve().parent
SOURCE, TARGET = HERE / "debrief.md", HERE / "debrief.docx"
ACCENT = RGBColor(0x1F, 0x3A, 0x5F)


def add_runs(paragraph, text):
    """**bold** spans become bold runs; everything else is plain text."""
    for i, part in enumerate(re.split(r"\*\*(.+?)\*\*", text)):
        if part:
            paragraph.add_run(part).bold = i % 2 == 1


def main():
    doc = Document()
    section = doc.sections[0]
    section.page_width, section.page_height = Inches(8.5), Inches(11)
    for side in ("left_margin", "right_margin", "top_margin", "bottom_margin"):
        setattr(section, side, Inches(1))
    normal = doc.styles["Normal"]
    normal.font.name, normal.font.size = "Calibri", Pt(10)
    normal.paragraph_format.space_after = Pt(0)

    for line in SOURCE.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        if line.startswith("# "):
            p = doc.add_paragraph()
            run = p.add_run(line[2:])
            run.bold, run.font.size, run.font.color.rgb = True, Pt(13), ACCENT
            p.paragraph_format.space_after = Pt(0)
        elif line.startswith("## "):
            p = doc.add_paragraph()
            run = p.add_run(line[3:])
            run.bold, run.font.size, run.font.color.rgb = True, Pt(11), ACCENT
            p.paragraph_format.space_before, p.paragraph_format.space_after = Pt(4), Pt(1)
        elif line.startswith("- "):
            add_runs(doc.add_paragraph(style="List Bullet"), line[2:])
        else:
            add_runs(doc.add_paragraph(), line)
    doc.save(TARGET)
    print("wrote {}".format(TARGET.relative_to(HERE.parents[2])))


if __name__ == "__main__":
    main()
