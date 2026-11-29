"""Build business-requirements-final.docx from Assignments/business-requirements.md.

The .md is the source; this keeps the Word copy identical to it. Run it from the repo root:

    docker compose run --rm --no-deps --entrypoint sh puller -c \
      "pip install --user -q python-docx && python Assignments/phase-02/deliverables/business-requirements-final.py"

Handles the subset of Markdown the BRD uses: '#' title, '##' headings, paragraphs,
'- ' bullets, pipe tables, **bold**, `code` and [links](url). The page is US Letter with
1" margins, body text 11 pt and tables 9 pt.
"""

import re
import sys
from pathlib import Path

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_LINE_SPACING
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor

SRC = Path("Assignments/business-requirements.md")
OUT = Path("Assignments/phase-02/deliverables/business-requirements-final.docx")
FONT = "Calibri"
INLINE = re.compile(r"\*\*(.+?)\*\*|`(.+?)`|\[([^\]]+)\]\(([^)]+)\)")


def add_hyperlink(paragraph, text, url, size, bold=False):
    part = paragraph.part
    r_id = part.relate_to(url, "http://schemas.openxmlformats.org/officeDocument/2006/relationships/hyperlink",
                          is_external=True)
    link = OxmlElement("w:hyperlink")
    link.set(qn("r:id"), r_id)
    run = OxmlElement("w:r")
    props = OxmlElement("w:rPr")
    for tag, val in (("w:color", "1F4E99"), ("w:u", "single")):
        el = OxmlElement(tag)
        el.set(qn("w:val"), val)
        props.append(el)
    sz = OxmlElement("w:sz")
    sz.set(qn("w:val"), str(int(size * 2)))
    props.append(sz)
    if bold:
        props.append(OxmlElement("w:b"))
    run.append(props)
    t = OxmlElement("w:t")
    t.text = text
    t.set(qn("xml:space"), "preserve")
    run.append(t)
    link.append(run)
    paragraph._p.append(link)


def add_inline(paragraph, text, size, bold=False):
    pos = 0
    for m in INLINE.finditer(text):
        if m.start() > pos:
            r = paragraph.add_run(text[pos:m.start()])
            r.bold, r.font.size = bold, Pt(size)
        if m.group(1) is not None:
            add_inline(paragraph, m.group(1), size, bold=True)
        elif m.group(2) is not None:
            r = paragraph.add_run(m.group(2))
            r.bold, r.font.size, r.font.name = bold, Pt(size - 1), "Consolas"
        else:
            add_hyperlink(paragraph, m.group(3), m.group(4), size, bold)
        pos = m.end()
    if pos < len(text):
        r = paragraph.add_run(text[pos:])
        r.bold, r.font.size = bold, Pt(size)


def tight(paragraph, before=0, after=2):
    fmt = paragraph.paragraph_format
    fmt.space_before, fmt.space_after = Pt(before), Pt(after)
    fmt.line_spacing_rule = WD_LINE_SPACING.SINGLE


def shade(cell, fill):
    props = cell._tc.get_or_add_tcPr()
    el = OxmlElement("w:shd")
    el.set(qn("w:val"), "clear")
    el.set(qn("w:color"), "auto")
    el.set(qn("w:fill"), fill)
    props.append(el)


def add_table(doc, rows):
    header, body = rows[0], rows[2:]  # rows[1] is the |---| separator
    table = doc.add_table(rows=1 + len(body), cols=len(header))
    table.style = "Table Grid"
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = False
    widths = column_widths([header] + body)
    for c, col in enumerate(table.columns):  # Word and LibreOffice lay out from the grid widths
        col.width = widths[c]
    for r, cells in enumerate([header] + body):
        for c, text in enumerate(cells):
            cell = table.cell(r, c)
            cell.width = widths[c]
            p = cell.paragraphs[0]
            tight(p, 0, 0)
            add_inline(p, text, 9, bold=(r == 0))
            if r == 0:
                shade(cell, "DCE6F2")
    gap = doc.add_paragraph()  # a 4 pt gap after the table (exact height, not the 11 pt mark)
    tight(gap, 0, 0)
    gap.paragraph_format.line_spacing_rule = WD_LINE_SPACING.EXACTLY
    gap.paragraph_format.line_spacing = Pt(4)
    return table


def column_widths(rows, total=6.5):
    """Share the 6.5" text width: each column gets at least its longest word (9 pt), and the rest
    goes by its longest cell, so short columns never break a word and long ones wrap least."""
    def plain(text):
        return INLINE.sub(lambda m: m.group(1) or m.group(2) or m.group(3), text)
    cols = range(len(rows[0]))
    floor = [max(len(w) for row in rows for w in plain(row[c]).split() or [""]) * 0.075 + 0.2 for c in cols]
    weight = [max(len(plain(row[c])) for row in rows) for c in cols]
    spare = total - sum(floor)
    extra = [spare * max(w - f / 0.075, 0) / max(sum(max(x - y / 0.075, 0) for x, y in zip(weight, floor)), 1)
             for w, f in zip(weight, floor)]
    return [Inches(f + e) for f, e in zip(floor, extra)]


def split_row(line):
    return [c.strip() for c in line.strip().strip("|").split("|")]


def build(src=SRC, out=OUT):
    lines = src.read_text(encoding="utf-8").splitlines()
    doc = Document()
    sec = doc.sections[0]
    sec.page_width, sec.page_height = Inches(8.5), Inches(11)
    for side in ("left_margin", "right_margin", "top_margin", "bottom_margin"):
        setattr(sec, side, Inches(1))
    normal = doc.styles["Normal"]
    normal.font.name, normal.font.size = FONT, Pt(11)
    normal.element.rPr.rFonts.set(qn("w:eastAsia"), FONT)

    i = 0
    while i < len(lines):
        line = lines[i]
        if not line.strip():
            i += 1
        elif line.startswith("# "):
            p = doc.add_paragraph()
            tight(p, 0, 2)
            r = p.add_run(line[2:])
            r.bold, r.font.size, r.font.color.rgb = True, Pt(15), RGBColor(0x1F, 0x3A, 0x5F)
            i += 1
        elif line.startswith("## "):
            p = doc.add_paragraph()
            tight(p, 5, 1)
            r = p.add_run(line[3:])
            r.bold, r.font.size, r.font.color.rgb = True, Pt(12), RGBColor(0x1F, 0x3A, 0x5F)
            i += 1
        elif line.startswith("|"):
            rows = []
            while i < len(lines) and lines[i].startswith("|"):
                rows.append(split_row(lines[i]))
                i += 1
            add_table(doc, rows)
        elif line.startswith("- "):
            p = doc.add_paragraph(style="List Bullet")
            tight(p, 0, 1)
            add_inline(p, line[2:], 11)
            i += 1
        else:
            p = doc.add_paragraph()
            tight(p, 0, 3)
            add_inline(p, line, 11)
            i += 1
    out.parent.mkdir(parents=True, exist_ok=True)
    doc.save(str(out))
    print("wrote {}".format(out))


if __name__ == "__main__":
    sys.exit(build())
