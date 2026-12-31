"""
AFTS FSIS — yearly marketing PDF (public lead magnet), the year's
counterpart of pipeline/build_monthly_marketing.py.

Two A4 pages in the monthly one-pager's style:
  page 1  the year: headline tiles, incidents per month, leading hazards,
          leading countries
  page 2  the Top 10 critical incidents of the year, drawn by the monthly
          renderer itself (render_marketing_pdf), so the table is the one
          readers already know from the monthly PDFs

Input: docs/data/yearly-summary-<YYYY>.json (docs/build_yearly_report_afts.py)
Output: <out-dir>/<YYYY>-annual-marketing.pdf

    python -m pipeline.build_yearly_marketing \
        --summary docs/data/yearly-summary-2026.json --out-dir docs/marketing
"""
from __future__ import annotations

import argparse
import io
import json
import os
import sys
from datetime import date
from typing import Any, Dict, List

from reportlab.pdfgen import canvas

from pipeline import build_monthly_marketing as mm
from pipeline.build_monthly_marketing import (
    A4, ALT, BAND, CONTENT_W, H_BOLD, H_ITAL, H_REG, INK, LINE, MARGIN_L,
    MARGIN_R, MUTED, NAVY, ORANGE, PAGE_H, PAGE_W, WHITE, _draw_letter_spaced,
    _text_w,
)

GREY_BAR = mm.HexColor("#D1D5DB")


def _stamp(s: Dict[str, Any]) -> str:
    if not s.get("closed"):
        d = date.fromisoformat(s["data_through"])
        return f"PREVIEW · DATA THROUGH {d.strftime('%-d %b %Y').upper()}"
    return f"UPDATED · {date.today().strftime('%-d %B %Y')}"


def _footer(c) -> None:
    foot_h = 46
    c.setFillColor(NAVY); c.rect(0, 0, PAGE_W, foot_h, fill=1, stroke=0)
    _draw_letter_spaced(c, MARGIN_L, foot_h / 2 - 2,
                        "ADVANCED FOOD-TECH SOLUTIONS · AFTS",
                        H_BOLD, 7.0, WHITE, tracking=0.8)
    right_top = "Food Process Engineering · Thermal Processing · Regulatory Compliance"
    right_bot = "advfood.tech · info@advfood.tech · Athens, Greece"
    c.setFont(H_REG, 7.0); c.setFillColor(WHITE)
    c.drawString(PAGE_W - MARGIN_R - _text_w(right_top, H_REG, 7.0), foot_h / 2 + 4, right_top)
    c.drawString(PAGE_W - MARGIN_R - _text_w(right_bot, H_REG, 7.0), foot_h / 2 - 8, right_bot)


def _section(c, y: float, title: str) -> float:
    sec_h = 22
    c.setFillColor(BAND)
    c.rect(MARGIN_L, y - sec_h, CONTENT_W, sec_h, fill=1, stroke=0)
    c.setFont(H_BOLD, 8.5); c.setFillColor(NAVY)
    c.drawString(MARGIN_L + 8, y - sec_h / 2 - 3, title)
    return y - sec_h


def _hbars(c, x: float, y: float, w: float, items: List, total: int,
           italic: bool, n: int = 10) -> float:
    items = items[:n]
    if not items:
        return y
    vmax = items[0][1] or 1
    label_w = w * 0.48
    bar_w = w - label_w - 64
    row = 19
    for name, cnt in items:
        y -= row
        font = H_ITAL if italic else H_REG
        label = name
        while label and _text_w(label, font, 8.5) > label_w - 6:
            label = label[:-1]
        if label != name:
            label = label.rstrip() + "…"
        c.setFont(font, 8.5); c.setFillColor(INK)
        c.drawString(x, y + 4, label)
        bw = max(2.0, bar_w * cnt / vmax)
        c.setFillColor(ORANGE)
        c.rect(x + label_w, y + 3, bw, 8, fill=1, stroke=0)
        c.setFont(H_BOLD, 8.5); c.setFillColor(NAVY)
        txt = f"{cnt:,}"
        c.drawString(x + label_w + bw + 5, y + 4, txt)
        c.setFont(H_REG, 7.2); c.setFillColor(MUTED)
        c.drawString(x + label_w + bw + 8 + _text_w(txt, H_BOLD, 8.5), y + 4,
                     f"{100.0 * cnt / total:.0f}%" if total else "")
    return y


def render_year_page(c, s: Dict[str, Any]) -> None:
    st = s["stats"]
    year = s["year"]
    y = PAGE_H

    y -= 32
    _draw_letter_spaced(c, MARGIN_L, y, "ADVANCED FOOD-TECH SOLUTIONS · AFTS",
                        H_BOLD, 7.2, NAVY, tracking=1.6)
    y -= 22
    c.setFont(H_BOLD, 14); c.setFillColor(NAVY)
    c.drawString(MARGIN_L, y, "FOOD SAFETY INTELLIGENCE SYSTEM")
    c.setFont(H_BOLD, 8); c.setFillColor(ORANGE)
    c.drawRightString(PAGE_W - MARGIN_R, y + 2, _stamp(s))
    y -= 38
    c.setFont(H_BOLD, 32); c.setFillColor(NAVY)
    c.drawString(MARGIN_L, y, f"{year} · THE YEAR IN RECALLS")
    y -= 16
    c.setStrokeColor(ORANGE); c.setLineWidth(2.2)
    c.line(MARGIN_L, y, PAGE_W - MARGIN_R, y)
    y -= 12

    # meta strip
    meta_h = 30
    meta_y = y - meta_h
    c.setFillColor(BAND)
    c.rect(MARGIN_L, meta_y, CONTENT_W, meta_h, fill=1, stroke=0)
    leading = mm.extract_leading_genus(s["leading_pathogen"]["name"])
    cells = [
        ("Annual Pathogen Surveillance ·", str(year), 0.00),
        (f"01 JAN – 31 DEC {year}", "", 0.24),
        (f"{st['notices']:,}", "NOTICES", 0.44),
        (str(st["sources"]), "SOURCES", 0.55),
        (str(st["cbotulinum"]), "C. BOTULINUM", 0.65),
        ("LEADING:", leading, 0.80),
    ]
    for top_text, bot_text, fx in cells:
        cx = MARGIN_L + CONTENT_W * fx + 8
        c.setFont(H_BOLD, 8.5 if top_text[:1].isdigit() else 7.2)
        c.setFillColor(NAVY)
        c.drawString(cx, meta_y + meta_h / 2 + 1.5, top_text)
        if bot_text:
            c.setFont(H_BOLD, 7.2)
            c.setFillColor(NAVY if bot_text == leading else MUTED)
            c.drawString(cx, meta_y + meta_h / 2 - 8, bot_text)
    y = meta_y - 18

    # four tiles
    tile_h = 80
    tile_y = y - tile_h
    q = CONTENT_W / 4.0
    c.setStrokeColor(LINE); c.setLineWidth(0.6)
    for i in (1, 2, 3):
        c.line(MARGIN_L + q * i, tile_y + 12, MARGIN_L + q * i, tile_y + tile_h - 12)
    for i, (num, lbl) in enumerate([
        (f"{st['total']:,}", "RECALL INCIDENTS"),
        (f"{st['tier1']:,}", "TIER-1 CRITICAL"),
        (str(st["outbreaks"]), "OUTBREAK EVENTS"),
        (str(st["countries"]), "COUNTRIES / TERRITORIES"),
    ]):
        cx = MARGIN_L + q * i + 12
        c.setFont(H_BOLD, 38); c.setFillColor(NAVY)
        c.drawString(cx, tile_y + 28, num)
        c.setFont(H_BOLD, 8); c.setFillColor(MUTED)
        c.drawString(cx + 2, tile_y + 14, lbl)
    y = tile_y - 14

    # month bars
    y = _section(c, y, f"§ INCIDENTS PER MONTH · {year}") - 8
    chart_h = 185
    base = y - chart_h + 18
    months = s["months"]
    vmax = max([m["total"] for m in months] + [1])
    step = 100 if vmax > 300 else 50
    top = ((vmax // step) + 1) * step
    plot_h = chart_h - 40
    sy = plot_h / top
    x0 = MARGIN_L + 26
    cw = (CONTENT_W - 26) / 12.0
    bw = cw * 0.6
    c.setFont(H_REG, 6.8)
    for v in range(0, top + 1, step):
        yy = base + v * sy
        c.setStrokeColor(LINE); c.setLineWidth(0.4)
        c.line(x0, yy, PAGE_W - MARGIN_R, yy)
        c.setFillColor(MUTED)
        c.drawRightString(x0 - 4, yy - 2, str(v))
    for i, m in enumerate(months):
        bx = x0 + i * cw + (cw - bw) / 2
        c.setFillColor(GREY_BAR)
        c.rect(bx, base, bw, m["total"] * sy, fill=1, stroke=0)
        c.setFillColor(ORANGE)
        c.rect(bx, base, bw, m["tier1"] * sy, fill=1, stroke=0)
        c.setFont(H_BOLD, 7.5); c.setFillColor(NAVY)
        if m["total"]:
            c.drawCentredString(bx + bw / 2, base + m["total"] * sy + 3, str(m["total"]))
        c.setFont(H_REG, 7.5); c.setFillColor(INK)
        c.drawCentredString(bx + bw / 2, base - 11, m["label"].upper())
    ly = y - 8
    c.setFillColor(GREY_BAR); c.rect(x0 + 4, ly - 1, 8, 8, fill=1, stroke=0)
    c.setFont(H_REG, 7.2); c.setFillColor(INK)
    c.drawString(x0 + 16, ly, "All incidents")
    c.setFillColor(ORANGE); c.rect(x0 + 80, ly - 1, 8, 8, fill=1, stroke=0)
    c.setFillColor(INK); c.drawString(x0 + 92, ly, "Tier-1")
    y = y - chart_h - 6

    # hazards | countries
    half = (CONTENT_W - 18) / 2.0
    y_sec = y
    c.setFillColor(BAND)
    c.rect(MARGIN_L, y_sec - 22, half, 22, fill=1, stroke=0)
    c.rect(MARGIN_L + half + 18, y_sec - 22, half, 22, fill=1, stroke=0)
    c.setFont(H_BOLD, 8.5); c.setFillColor(NAVY)
    c.drawString(MARGIN_L + 8, y_sec - 14, "§ LEADING HAZARDS")
    c.drawString(MARGIN_L + half + 26, y_sec - 14, "§ LEADING COUNTRIES")
    total = st["total"]
    y1 = _hbars(c, MARGIN_L + 4, y_sec - 26, half - 4, s["hazards"], total, True)
    y2 = _hbars(c, MARGIN_L + half + 22, y_sec - 26, half - 4, s["countries"], total, False)
    y = min(y1, y2) - 12

    # note
    note = ("Counts are incidents: several notices for one event count once. "
            "Country as published by the source. Page 2: the ten most critical incidents of the year.")
    c.setFont(H_REG, 7.2); c.setFillColor(MUTED)
    for ln in mm._wrap(note, H_REG, 7.2, CONTENT_W):
        c.drawString(MARGIN_L, y, ln); y -= 9.5
    y -= 6

    # call to action band
    band_h = 40
    if y - band_h > 58:
        c.setFillColor(ALT)
        c.rect(MARGIN_L, y - band_h, CONTENT_W, band_h, fill=1, stroke=0)
        c.setStrokeColor(ORANGE); c.setLineWidth(2)
        c.line(MARGIN_L, y - band_h, MARGIN_L, y)
        c.setFont(H_BOLD, 9); c.setFillColor(NAVY)
        c.drawString(MARGIN_L + 12, y - 16,
                     f"The full {year} subscriber report, weekly and monthly editions, and the live dashboard")
        c.setFont(H_REG, 8.5); c.setFillColor(ORANGE)
        url_text = "advfood.tech/fsis-home"
        c.drawString(MARGIN_L + 12, y - 30, url_text)
        c.linkURL("https://www.advfood.tech/fsis-home",
                  (MARGIN_L + 12, y - 33, MARGIN_L + 12 + _text_w(url_text, H_REG, 8.5), y - 22),
                  relative=0, thickness=0)

    _footer(c)


def _top10_monthdata(s: Dict[str, Any]) -> Dict[str, Any]:
    rows = [{
        "date": it.get("date", ""),
        "pathogen": it.get("pathogen_raw") or it.get("pathogen", ""),
        "outbreak": bool(it.get("outbreak")),
        "company": it.get("company") or "",
        "country": it.get("country") or "",
        "product": it.get("product") or "",
        "source": it.get("source") or "",
        "url": it.get("url") or "",
    } for it in s.get("top10") or []]
    st = s["stats"]
    return {
        "month_tag": f"{s['year']} · FULL YEAR",
        "period_line": f"01 JAN – 31 DEC {s['year']}",
        "updated_stamp": _stamp(s),
        "total_recalls": st["total"], "tier1": st["tier1"], "outbreaks": st["outbreaks"],
        "leading_pathogen": s["leading_pathogen"]["name"],
        "section_title": f"§ TOP {len(rows)} CRITICAL INCIDENTS OF {s['year']}",
        "meta_label": "Annual Pathogen Surveillance ·",
        "rows": rows,
    }


def render_yearly_marketing_pdf(out_path: str, s: Dict[str, Any]) -> str:
    from pypdf import PdfReader, PdfWriter
    buf1 = io.BytesIO()
    c = canvas.Canvas(buf1, pagesize=A4)
    c.setTitle(f"FSIS · Annual Food-Safety Surveillance · {s['year']}")
    c.setAuthor("Advanced Food-Tech Solutions")
    render_year_page(c, s)
    c.showPage(); c.save()

    tmp2 = out_path + ".p2.tmp"
    mm.render_marketing_pdf(tmp2, _top10_monthdata(s))
    w = PdfWriter()
    w.append(PdfReader(io.BytesIO(buf1.getvalue())))
    w.append(PdfReader(tmp2))
    w.add_metadata({"/Title": f"FSIS · Annual Food-Safety Surveillance · {s['year']}",
                    "/Author": "Advanced Food-Tech Solutions"})
    with open(out_path, "wb") as f:
        w.write(f)
    os.remove(tmp2)
    return out_path


def main() -> int:
    ap = argparse.ArgumentParser(description="Render the FSIS yearly marketing PDF.")
    ap.add_argument("--summary", required=True)
    ap.add_argument("--out-dir", required=True)
    a = ap.parse_args()
    if not os.path.exists(a.summary):
        print(f"ERROR: summary file not found: {a.summary}", file=sys.stderr)
        return 2
    with open(a.summary, encoding="utf-8") as f:
        s = json.load(f)
    os.makedirs(a.out_dir, exist_ok=True)
    out = os.path.join(a.out_dir, f"{s['year']}-annual-marketing.pdf")
    render_yearly_marketing_pdf(out, s)
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
