"""
AFTS Food Safety Intelligence System — Yearly Report Generator
===============================================================
Runs once a year from afts-monthly-report.yml on the January run (after
December has closed), and on manual dispatch with force_year.

Inputs:
  docs/data/recalls.xlsx  (Recalls sheet only — never Pending or NEWS)

Outputs:
  docs/<YYYY>-Y.html                    — subscriber yearly report (gated)
  docs/data/yearly-summary-<YYYY>.json  — payload for the yearly marketing
                                          one-pager and a future mailer

Every figure is computed by the SAME functions the monthly reports use
(compute_month_stats, pipeline._incident_id, pipeline._outbreak_id), so
a month in the yearly table is exactly the figure the monthly edition of
that month prints, and the year's headline counts follow the same
incident / outbreak-event rules.

Why the twelve monthly totals do not add up to the yearly total: one
incident whose notices fall in two months (a recall in late January,
expanded in early February) is one incident in each month's report and
ONE incident in the year. The report states the difference instead of
hiding it.

No AI narrative. Every sentence in the report is built from the computed
numbers, so the text cannot say anything the register does not.

A year that has not closed renders as a PREVIEW, labelled with the last
date in the register; the summary JSON then carries "closed": false.
"""
from __future__ import annotations

import argparse
import json
import logging
import re
import sys
from collections import Counter
from datetime import date, datetime, timezone
from html import escape
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parent            # docs/
REPO = ROOT.parent
# docs/ FIRST: the repo root carries an older build_monthly_report_afts.py,
# and the yearly report must use the one the monthly workflow runs.
sys.path.insert(0, str(ROOT))
if str(REPO) not in sys.path:
    sys.path.append(str(REPO))

import build_monthly_report_afts as M            # noqa: E402

weekly = M.weekly

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("yearly")

ORANGE = M.BRAND_ORANGE
BLACK = M.BRAND_BLACK
RED = M.TIER1_RED
VIOLET = M.OUTBREAK_VIO

MONTH_ABBR = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
              "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


# ---------------------------------------------------------------------------
# Counting — the monthly rules, applied to a twelve-month window
# ---------------------------------------------------------------------------

def rows_by_incident(rows: List[Dict]) -> List[Dict]:
    """One row per incident, first row of each incident kept (the same rule
    compute_month_stats applies to its distributions)."""
    try:
        from pipeline._incident_id import derive as _iid_of
    except Exception:                                    # noqa: BLE001
        return list(rows)
    out, seen = [], set()
    for r in rows:
        iid = _iid_of(r)
        if iid:
            if iid in seen:
                continue
            seen.add(iid)
        out.append(r)
    return out


def hazard_label(r: Dict) -> str:
    """The canonical hazard bucket compute_month_stats counts a row under."""
    p = (r.get("Pathogen") or "").strip()
    if not p:
        return ""
    _, canon = weekly.severity_score(p)
    return M._parent_pathogen_label(canon)


def outbreak_events(rows: List[Dict]) -> List[Dict]:
    """One representative row per outbreak EVENT, grouped exactly as
    pipeline._outbreak_id.count_events counts them (cross-agency duplicates
    removed first, then high-confidence investigation ids merged, every
    other flagged row its own event). len(result) == count_events(rows)."""
    from pipeline._outbreak_id import derive, dedupe_outbreak_flags
    rows = list(rows)
    dups = {id(x) for x in dedupe_outbreak_flags(rows)}
    rows = [r for r in rows if id(r) not in dups]
    groups: Dict[str, List[Dict]] = {}
    singles: List[Dict] = []
    for r in rows:
        oid, conf, _ = derive(r)
        if not oid:
            if weekly.safe_int(r.get("Outbreak")) == 1:
                singles.append(r)
            continue
        if conf != "high":
            singles.append(r)
            continue
        groups.setdefault(oid, []).append(r)
    events = []
    for oid, members in groups.items():
        members = sorted(members, key=lambda x: str(x.get("Date") or ""))
        rep = dict(members[0])
        rep["_n_notices"] = len(members)
        rep["_last_date"] = str(members[-1].get("Date") or "")[:10]
        events.append(rep)
    for r in singles:
        rep = dict(r)
        rep["_n_notices"] = 1
        rep["_last_date"] = str(r.get("Date") or "")[:10]
        events.append(rep)
    events.sort(key=lambda x: str(x.get("Date") or ""))
    return events


# Values a source publishes in the Country field that are not one country:
# a bloc, an unknown origin, or two countries in one cell. The tables show
# the field as published; the COUNT of countries or territories splits the
# pairs and drops the rest, so "Belgium / France" is two countries already
# counted and "European Union" is none.
_NOT_A_COUNTRY = {"", "unknown", "unknown origin", "european union",
                  "multiple eu/eea + uk", "comesa", "multiple", "various"}
_COUNTRY_ALIASES = {"korea, south": "South Korea"}


def country_parts(value: str) -> List[str]:
    v = (value or "").strip()
    if v.lower() in _NOT_A_COUNTRY:
        return []
    if v.lower() in _COUNTRY_ALIASES:
        return [_COUNTRY_ALIASES[v.lower()]]
    v = re.sub(r"\s*\([^)]*\)", "", v)
    out = []
    for part in re.split(r"\s*/\s*|\s*,\s*|\s+\+\s+", v):
        part = part.strip()
        if part and part.lower() not in _NOT_A_COUNTRY:
            out.append(part)
    return out


def distinct_countries(counter: Counter) -> List[str]:
    names = set()
    for k in counter:
        names.update(country_parts(k))
    return sorted(names)


def carry_overs(yr: List[Dict], year: int) -> List[Dict]:
    """Every incident and outbreak event that a monthly edition counts
    again because a later notice of it fell in a later month."""
    out = []
    try:
        from pipeline._incident_id import derive as _iid_of
    except Exception:                                    # noqa: BLE001
        _iid_of = None
    if _iid_of:
        groups: Dict[str, List[Dict]] = {}
        for r in yr:
            i = _iid_of(r)
            if i:
                groups.setdefault(i, []).append(r)
        for i, g in groups.items():
            ms = sorted({str(r.get("Date"))[:7] for r in g})
            if len(ms) > 1:
                g = sorted(g, key=lambda r: str(r.get("Date")))
                out.append({"kind": "incident", "first": ms[0], "again": ms[1:],
                            "company": g[0].get("Company", ""),
                            "product": g[0].get("Product", ""),
                            "source": g[0].get("Source", ""), "ref": i})
    year_events = outbreak_events(yr)
    year_urls = {e.get("URL") for e in year_events}

    def _first_month(e):
        key = str(e.get("Company") or "").lower()[:12]
        hits = [str(x.get("Date"))[:7] for x in year_events
                if key and str(x.get("Company") or "").lower()[:12] == key]
        return min(hits) if hits else ""
    for m in range(1, 13):
        a, b = M.month_bounds(year, m)
        for e in outbreak_events(M.filter_month(yr, a, b)):
            if e.get("URL") not in year_urls:
                out.append({"kind": "outbreak", "first": _first_month(e),
                            "again": [f"{year}-{m:02d}"],
                            "company": e.get("Company", ""), "product": e.get("Product", ""),
                            "source": e.get("Source", ""), "ref": e.get("URL", "")})
    return out


def compute_year(all_rows: List[Dict], year: int) -> Dict[str, Any]:
    y0, y1 = date(year, 1, 1), date(year, 12, 31)
    yr = M.filter_month(all_rows, y0, y1)
    prev = M.filter_month(all_rows, date(year - 1, 1, 1), date(year - 1, 12, 31))
    stats = M.compute_month_stats(yr, prev)
    # earliest notice first, so each incident is represented by its first
    # notice (its month, its date) in every table below
    dist = rows_by_incident(sorted(yr, key=lambda r: str(r.get("Date") or "")))

    hazards, hazards_t1 = Counter(), Counter()
    for r in dist:
        h = hazard_label(r)
        if not h:
            continue
        hazards[h] += 1
        if weekly.safe_int(r.get("Tier")) == 1:
            hazards_t1[h] += 1
    countries = Counter((r.get("Country") or "").strip() or "Unknown" for r in dist)
    sources = Counter((r.get("Source") or "").strip() for r in dist
                      if (r.get("Source") or "").strip())

    # Month by month, ADDING UP TO THE YEAR. Each incident and each
    # outbreak event is counted once, in the month of its first notice:
    # the figures for month m are the year-to-date counts at the end of m
    # minus those at the end of m-1, with the monthly counting rules. The
    # monthly EDITION of a month also counts an incident that started
    # earlier and had a later notice (an update, an expansion, a CDC
    # investigation update) in that month — that is right for a monthly
    # report and wrong for a year table, where it would count twice. The
    # edition figures are kept alongside, and every item the editions
    # count twice is named (carry_overs).
    months = []
    prev_cum = {"total": 0, "tier1": 0, "outbreaks": 0}
    for m in range(1, 13):
        a, b = M.month_bounds(year, m)
        mr = M.filter_month(all_rows, a, b)
        ms = M.compute_month_stats(mr, [])
        cum = M.compute_month_stats(M.filter_month(all_rows, y0, b), [])
        row = {
            "month": f"{year}-M{m:02d}", "label": MONTH_ABBR[m - 1],
            "name": date(year, m, 1).strftime("%B"),
            "notices": len(mr),
            "edition_total": ms["total"], "edition_tier1": ms["tier1"],
            "edition_outbreaks": ms["outbreaks"],
            "leading": ms["top_pathogen"][0] if ms["total"] else "",
        }
        for k in ("total", "tier1", "outbreaks"):
            row[k] = cum[k] - prev_cum[k]
            if row[k] < 0:
                raise SystemExit(f"{row['month']}: year-to-date {k} fell "
                                 f"({prev_cum[k]} -> {cum[k]}) — refusing to publish")
            prev_cum[k] = cum[k]
        months.append(row)
    for k in ("total", "tier1", "outbreaks"):
        if sum(m[k] for m in months) != stats[k]:
            raise SystemExit(f"months do not add up to the year on {k} — refusing to publish")
    carry = carry_overs(yr, year)

    events = outbreak_events(yr)
    if len(events) != stats["outbreaks"]:
        raise SystemExit(
            f"outbreak event list ({len(events)}) disagrees with "
            f"count_events ({stats['outbreaks']}) — refusing to publish")

    cbot = [r for r in dist if hazard_label(r) == "Clostridium botulinum"]
    cbot.sort(key=lambda x: str(x.get("Date") or ""))

    # Top 25: monthly ranking rule, one slot per outbreak event AND per
    # incident (a 20-fiche Leclerc event is one incident, one slot).
    from pipeline._outbreak_id import one_row_per_event
    ranked = weekly.rank_top_recalls(yr, n=len(yr))
    ranked = one_row_per_event(ranked, yr)
    try:
        from pipeline._incident_id import derive as _iid_of
    except Exception:                                    # noqa: BLE001
        _iid_of = lambda _r: None                        # noqa: E731
    top, seen = [], set()
    for r in ranked:
        company = str(r.get("Company") or "").lower()
        is_cdc = ("cdc" in str(r.get("Source") or "").lower()
                  or "cdc.gov" in str(r.get("URL") or "").lower())
        if is_cdc and ("nara organics" in company or "clover hill" in company):
            continue                                     # monthly rule
        iid = _iid_of(r)
        if iid:
            if iid in seen:
                continue
            seen.add(iid)
        top.append(r)
        if len(top) == 25:
            break

    dates = sorted(str(r.get("Date") or "")[:10] for r in yr if r.get("Date"))
    return {
        "year": year, "rows": yr, "dist": dist, "stats": stats,
        "notices": len(yr), "prev_total": stats["prev_total"],
        "hazards": hazards, "hazards_t1": hazards_t1,
        "countries": countries, "sources": sources,
        "n_countries": len(distinct_countries(countries)),
        "n_sources": len(sources),
        "months": months, "carry_overs": carry, "events": events, "cbot": cbot, "top": top,
        "first_date": dates[0] if dates else "",
        "last_date": dates[-1] if dates else "",
    }


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------

def _pct(a: int, b: int, nd: int = 0) -> str:
    if not b:
        return "–"
    v = 100.0 * a / b
    return f"{v:.{nd}f}%"


def _fmt(n: int) -> str:
    return f"{n:,}"


def _src(s: str) -> str:
    return weekly.AUTHORITY_DISPLAY.get(s, s)


def _country(c: str) -> str:
    return weekly._country_display(c)


def _monthly_css() -> str:
    """The stylesheet of the newest monthly report on disk, so the yearly
    edition always matches the monthly look. Fallback: a minimal sheet."""
    files = sorted(ROOT.glob("20[0-9][0-9]-M[0-9][0-9].html"))
    for f in reversed(files):
        m = re.search(r"<style>(.*?)</style>", f.read_text(encoding="utf-8"), re.S)
        if m:
            return m.group(1)
    return ("body{font-family:'Times New Roman',serif;color:#1f2937;}"
            ".page{max-width:980px;margin:0 auto;padding:36px 44px;}"
            "table{border-collapse:collapse;width:100%;}"
            "td,th{padding:6px;border-bottom:1px solid #e5e7eb;text-align:left;}")


EXTRA_CSS = f"""
.yr-bars svg{{width:100%;height:auto;display:block;}}
table.yr{{width:100%;border-collapse:collapse;font-size:12px;margin-top:6px;}}
table.yr th{{background:{BLACK};color:#fff;font-family:'DM Mono',monospace;font-size:9.5px;
font-weight:700;padding:7px 8px;text-align:left;letter-spacing:0.08em;text-transform:uppercase;}}
table.yr td{{padding:6px 8px;border-bottom:1px solid #e5e7eb;vertical-align:top;}}
table.yr td.n{{text-align:right;font-family:'DM Mono',monospace;white-space:nowrap;}}
table.yr tr.tot td{{font-weight:700;border-top:2px solid {BLACK};}}
table.yr td.d{{font-family:'DM Mono',monospace;white-space:nowrap;color:#6b7280;}}
.two-col{{display:grid;grid-template-columns:1fr 1fr;gap:22px;}}
@media(max-width:760px){{.two-col{{grid-template-columns:1fr;}}}}
.bar{{display:inline-block;height:9px;background:{ORANGE};vertical-align:middle;margin-right:6px;}}
.preview-banner{{background:#fff7ed;border:1px solid {ORANGE};color:{BLACK};padding:10px 14px;
font-family:'DM Mono',monospace;font-size:11px;letter-spacing:0.04em;margin-bottom:22px;}}
"""


def svg_month_bars(months: List[Dict], w: int = 880, h: int = 230) -> str:
    pad_l, pad_r, pad_t, pad_b = 40, 10, 22, 30
    cw = (w - pad_l - pad_r) / 12.0
    vmax = max([m["total"] for m in months] + [1])
    step = 100 if vmax > 300 else 50
    top = ((vmax // step) + 1) * step
    sy = (h - pad_t - pad_b) / top
    out = [f'<svg viewBox="0 0 {w} {h}" xmlns="http://www.w3.org/2000/svg" '
           f'role="img" aria-label="Incidents per month">']
    for v in range(0, top + 1, step):
        yv = h - pad_b - v * sy
        out.append(f'<line x1="{pad_l}" x2="{w - pad_r}" y1="{yv:.1f}" y2="{yv:.1f}" '
                   f'stroke="#e5e7eb" stroke-width="1"/>')
        out.append(f'<text x="{pad_l - 6}" y="{yv + 3:.1f}" text-anchor="end" '
                   f'font-size="9" font-family="DM Mono,monospace" fill="#6b7280">{v}</text>')
    bw = cw * 0.62
    for i, m in enumerate(months):
        x = pad_l + i * cw + (cw - bw) / 2
        ht, h1 = m["total"] * sy, m["tier1"] * sy
        y_base = h - pad_b
        out.append(f'<rect x="{x:.1f}" y="{y_base - ht:.1f}" width="{bw:.1f}" '
                   f'height="{ht:.1f}" fill="#d1d5db"/>')
        out.append(f'<rect x="{x:.1f}" y="{y_base - h1:.1f}" width="{bw:.1f}" '
                   f'height="{h1:.1f}" fill="{ORANGE}"/>')
        if m["total"]:
            out.append(f'<text x="{x + bw / 2:.1f}" y="{y_base - ht - 5:.1f}" '
                       f'text-anchor="middle" font-size="10" font-weight="700" '
                       f'font-family="DM Mono,monospace" fill="{BLACK}">{m["total"]}</text>')
        out.append(f'<text x="{x + bw / 2:.1f}" y="{h - 12}" text-anchor="middle" '
                   f'font-size="10" font-family="DM Mono,monospace" fill="#374151">'
                   f'{m["label"]}</text>')
    out.append(f'<rect x="{pad_l}" y="4" width="10" height="10" fill="#d1d5db"/>'
               f'<text x="{pad_l + 14}" y="13" font-size="10" font-family="DM Sans,sans-serif" '
               f'fill="#374151">All incidents</text>'
               f'<rect x="{pad_l + 104}" y="4" width="10" height="10" fill="{ORANGE}"/>'
               f'<text x="{pad_l + 118}" y="13" font-size="10" font-family="DM Sans,sans-serif" '
               f'fill="#374151">Tier-1 incidents</text>')
    out.append("</svg>")
    return "".join(out)


def _sec(num: str, title: str) -> str:
    return (f'<div class="sec-head"><span class="sec-num">§ {num}</span>'
            f'<h2 class="sec-title">{escape(title)}</h2><span class="sec-rule"></span></div>')


def _link(url: str, text: str) -> str:
    url = (url or "").strip()
    if not url:
        return escape(text)
    return f'<a href="{escape(url)}" target="_blank" rel="noopener">{escape(text)} &rarr;</a>'


def narrative(Y: Dict[str, Any]) -> List[str]:
    s = Y["stats"]
    total, t1, ob = s["total"], s["tier1"], s["outbreaks"]
    hz = Y["hazards"].most_common(3)
    months = [m for m in Y["months"] if m["total"]]
    busiest = max(months, key=lambda m: m["total"]) if months else None
    quietest = min(months, key=lambda m: m["total"]) if months else None
    fr = Y["countries"].get("France", 0)
    cb = len(Y["cbot"])
    cb_c = Counter((r.get("Country") or "").strip() for r in Y["cbot"]).most_common(1)
    p = []
    p.append(
        f"In {Y['year']} the AFTS register recorded <strong>{_fmt(total)} food-safety "
        f"recall incidents</strong>, drawn from {_fmt(Y['notices'])} regulator notices, "
        f"reported from {Y['n_countries']} countries or territories by {Y['n_sources']} "
        f"regulatory sources. <strong>{_fmt(t1)}</strong> of them "
        f"({_pct(t1, total)}) were Tier-1, an immediate public-health hazard, and "
        f"<strong>{ob}</strong> distinct outbreak events were linked to confirmed human illness.")
    if hz:
        lead = ", ".join(f"<em>{escape(n)}</em> ({_fmt(c)}, {_pct(c, total)})" for n, c in hz)
        p.append(f"The three leading hazards were {lead}. Together they account for "
                 f"{_pct(sum(c for _, c in hz), total)} of the year's incidents.")
    if busiest and quietest:
        p.append(f"The busiest month was {busiest['name']} with {busiest['total']} incidents "
                 f"and the quietest was {quietest['name']} with {quietest['total']}. Monthly counts "
                 f"follow regulators' publication volume as well as the hazard signal, so they "
                 f"are read as a record of what was published, not as a trend in incidence.")
    if fr:
        p.append(f"France reported {_fmt(fr)} incidents ({_pct(fr, total)}). RappelConso publishes "
                 f"one fiche per product or lot, so this reflects France's transparent, item-level "
                 f"publication practice more than a higher true incidence.")
    if cb:
        extra = ""
        if cb_c and cb_c[0][0]:
            extra = f", {cb_c[0][1]} of them in {escape(_country(cb_c[0][0]))}"
        p.append(f"<em>Clostridium botulinum</em> appeared in {cb} incidents{extra}. For "
                 f"low-acid and acidified foods these are process-control failures: "
                 f"under-processing, loss of container integrity, or a product sold as shelf "
                 f"stable without a validated process. They are listed in full in § 07.")
    return p


def build_html(Y: Dict[str, Any], closed: bool, is_rebuild: bool,
               site_url: str, dashboard_url: str) -> str:
    s = Y["stats"]
    year = Y["year"]
    total, t1, ob = s["total"], s["tier1"], s["outbreaks"]
    lead_name, lead_n = s["top_pathogen"]
    today = date.today()
    last = datetime.strptime(Y["last_date"], "%Y-%m-%d").date() if Y["last_date"] else today
    if not closed:
        label = f"PREVIEW · DATA THROUGH {last.strftime('%d %b %Y').upper()}"
    elif is_rebuild:
        label = f"UPDATED · {today.strftime('%d %B %Y')}"
    else:
        label = f"PUBLISHED · {today.strftime('%d %B %Y')}"

    banner = ""
    if not closed:
        banner = (f'<div class="preview-banner">PREVIEW EDITION — the year has not closed. '
                  f'Figures cover notices dated 1 January to {last.strftime("%d %B %Y")} and '
                  f'will change. The final {year} edition is built on 1 January {year + 1}.</div>')

    # KPI strip
    kpis = [
        ("Incidents", _fmt(total), "", f"{_fmt(Y['notices'])} notices"),
        ("Tier-1", _fmt(t1), "red", f"{_pct(t1, total)} of incidents"),
        ("Outbreaks", str(ob), "vio", "distinct events"),
        ("Countries", str(Y["n_countries"]), "", "or territories"),
        ("Sources", str(Y["n_sources"]), "", "regulators reporting"),
        ("Leading hazard", escape(lead_name), "orange", f"{_fmt(lead_n)} incidents"),
    ]
    kpi_html = "".join(
        f'<div class="kpi"><div class="kpi-label">{lbl}</div>'
        f'<div class="kpi-value {cls}">{val}</div><div class="kpi-top">{sub}</div></div>'
        for lbl, val, cls, sub in kpis)

    paras = "".join(f"<p>{italicise(p)}</p>" for p in narrative(Y))

    # §02 months
    def _ed(m):
        link = _link(site_url + "/" + m["month"] + ".html", "report") if m["notices"] else ""
        if (m["edition_total"], m["edition_outbreaks"]) != (m["total"], m["outbreaks"]):
            link += (f' <span class="d">({m["edition_total"]} incidents, '
                     f'{m["edition_outbreaks"]} outbreaks)</span>')
        return link
    mrows = "".join(
        f'<tr><td>{m["label"]} {year}</td><td class="n">{m["notices"]}</td>'
        f'<td class="n">{m["total"]}</td><td class="n">{m["tier1"]}</td>'
        f'<td class="n">{_pct(m["tier1"], m["total"])}</td><td class="n">{m["outbreaks"]}</td>'
        f'<td><em>{escape(m["leading"])}</em></td><td>{_ed(m)}</td></tr>'
        for m in Y["months"])
    mrows += (f'<tr class="tot"><td>Year {year}</td><td class="n">{_fmt(Y["notices"])}</td>'
              f'<td class="n">{_fmt(total)}</td><td class="n">{_fmt(t1)}</td>'
              f'<td class="n">{_pct(t1, total)}</td><td class="n">{ob}</td>'
              f'<td><em>{escape(lead_name)}</em></td><td></td></tr>')
    span_note = ""
    if Y["carry_overs"]:
        def _mon(ym):
            return date(int(ym[:4]), int(ym[5:7]), 1).strftime("%B")
        items = []
        for c in Y["carry_overs"]:
            again = ", ".join(_mon(x) for x in c["again"])
            what = "outbreak" if c["kind"] == "outbreak" else "incident"
            first = f"first notice in {_mon(c['first'])}; " if c["first"] else ""
            items.append(f'{escape(_src(str(c["source"])))} — {escape(str(c["company"]))}, '
                         f'{escape(_trim(str(c["product"]), 70))} ({what}; {first}a later '
                         f'notice in {again})')
        span_note = ('<p class="sec-caption">Each incident and outbreak event is counted '
                     'once, in the month of its first notice, so the twelve months add up to '
                     'the year. A monthly edition also counts an earlier incident when a later '
                     'notice of it (an update, an expansion, an investigation update) falls in '
                     'that month; where that makes an edition differ, its own figures are shown '
                     'in brackets. The items concerned: ' + "; ".join(items) + '.</p>')

    # §03 hazards
    hz_rows = []
    top_h = Y["hazards"].most_common(20)
    hmax = top_h[0][1] if top_h else 1
    for name, c in top_h:
        bw = max(2, int(160 * c / hmax))
        hz_rows.append(
            f'<tr><td><em>{escape(name)}</em></td><td class="n">{_fmt(c)}</td>'
            f'<td class="n">{_pct(c, total, 1)}</td><td class="n">{_fmt(Y["hazards_t1"].get(name, 0))}</td>'
            f'<td><span class="bar" style="width:{bw}px"></span></td></tr>')
    other_h = sum(Y["hazards"].values()) - sum(c for _, c in top_h)
    if other_h:
        hz_rows.append(f'<tr><td>All other hazards</td><td class="n">{_fmt(other_h)}</td>'
                       f'<td class="n">{_pct(other_h, total, 1)}</td><td class="n"></td><td></td></tr>')

    # §04 countries / §05 sources
    def _rank_table(counter: Counter, n: int, disp) -> str:
        rows = []
        for i, (k, c) in enumerate(counter.most_common(n), 1):
            rows.append(f'<tr><td class="n">{i}</td><td>{escape(disp(k))}</td>'
                        f'<td class="n">{_fmt(c)}</td><td class="n">{_pct(c, total, 1)}</td></tr>')
        rest = sum(counter.values()) - sum(c for _, c in counter.most_common(n))
        if rest:
            rows.append(f'<tr><td></td><td>All others ({len(counter) - n})</td>'
                        f'<td class="n">{_fmt(rest)}</td><td class="n">{_pct(rest, total, 1)}</td></tr>')
        return "".join(rows)

    # §06 outbreaks
    ev_rows = "".join(
        f'<tr><td class="d">{escape(str(e.get("Date") or "")[:10])}</td>'
        f'<td><em>{escape(hazard_label(e) or str(e.get("Pathogen") or ""))}</em></td>'
        f'<td><strong>{escape(str(e.get("Company") or "—"))}</strong></td>'
        f'<td>{escape(_trim(str(e.get("Product") or ""), 110))}</td>'
        f'<td>{escape(_country(str(e.get("Country") or "")))}</td>'
        f'<td>{_link(str(e.get("URL") or ""), _src(str(e.get("Source") or "")))}</td></tr>'
        for e in Y["events"])

    # §07 C. botulinum
    cb_rows = "".join(
        f'<tr><td class="d">{escape(str(r.get("Date") or "")[:10])}</td>'
        f'<td><strong>{escape(str(r.get("Company") or "—"))}</strong></td>'
        f'<td>{escape(_trim(str(r.get("Product") or ""), 120))}</td>'
        f'<td>{escape(_country(str(r.get("Country") or "")))}</td>'
        f'<td>{_link(str(r.get("URL") or ""), _src(str(r.get("Source") or "")))}</td></tr>'
        for r in Y["cbot"])
    cb_countries = Counter((r.get("Country") or "").strip() or "Unknown" for r in Y["cbot"])
    cb_cap = ", ".join(f"{escape(_country(k))} {v}" for k, v in cb_countries.most_common())

    # §08 top 25
    top_html = "".join(weekly.render_top5_row(i + 1, r) for i, r in enumerate(Y["top"]))

    css = _monthly_css()
    gen = datetime.now(timezone.utc).strftime("%d %B %Y")
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>AFTS Yearly · {year}</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Syne:wght@700;800&family=DM+Sans:wght@400;500;700&family=DM+Mono:wght@400;500;700&display=swap" rel="stylesheet">
<style>{css}
{EXTRA_CSS}</style>
</head><body><div class="page">

<div class="mast">
  <div>
    <div class="brand">Advanced Food-Tech Solutions <em>·</em> AFTS</div>
    <div class="tagline">Food Safety Intelligence System · Yearly Report</div>
    <div class="pubdate"><strong>{escape(label)}</strong></div>
  </div>
  <div class="pill">Subscriber edition</div>
</div>

<h1 class="r-title">The year in food-safety recalls · <span class="accent">{year}</span></h1>
<p class="sub">1 January – 31 December {year} · Recalls register · incidents, not notices</p>
{banner}
<div class="kpi-strip">{kpi_html}</div>

{_sec("01", "The Year at a Glance")}
<div class="analysis">{paras}</div>

{_sec("02", "Month by Month")}
<p class="sec-caption">Incidents by the month of their first notice. Grey bars: all incidents; orange: Tier-1.</p>
<div class="heat-panel yr-bars">{svg_month_bars(Y["months"])}</div>
<table class="yr"><thead><tr><th>Month</th><th>Notices</th><th>Incidents</th><th>Tier-1</th>
<th>Tier-1 share</th><th>Outbreaks</th><th>Leading hazard</th><th>Edition</th></tr></thead>
<tbody>{mrows}</tbody></table>
{span_note}

{_sec("03", "Hazards of the Year")}
<p class="sec-caption">Incidents by hazard, serovars rolled up to their organism. Tier-1 column: incidents of that hazard classed Tier-1.</p>
<table class="yr"><thead><tr><th>Hazard</th><th>Incidents</th><th>Share</th><th>Tier-1</th><th></th></tr></thead>
<tbody>{"".join(hz_rows)}</tbody></table>

<div class="two-col">
<div>
{_sec("04", "Countries & Territories")}
<p class="sec-caption">As published by the source. {Y["n_countries"]} distinct countries or territories once blocs ("European Union") and unknown origins are set aside and two-country cells are split.</p>
<table class="yr"><thead><tr><th>#</th><th>Country / territory</th><th>Incidents</th><th>Share</th></tr></thead>
<tbody>{_rank_table(Y["countries"], 20, _country)}</tbody></table>
</div>
<div>
{_sec("05", "Reporting Sources")}
<p class="sec-caption">{Y["n_sources"]} sources published at least one in-scope notice in {year}.</p>
<table class="yr"><thead><tr><th>#</th><th>Source</th><th>Incidents</th><th>Share</th></tr></thead>
<tbody>{_rank_table(Y["sources"], 20, _src)}</tbody></table>
</div>
</div>

{_sec("06", "Outbreak Events")}
<p class="sec-caption">{ob} distinct events whose notices cite confirmed human cases or epidemiologically linked illness. One line per event, showing the notice of record (FDA first where an FDA notice exists).</p>
<table class="yr"><thead><tr><th>First notice</th><th>Hazard</th><th>Company</th><th>Product</th>
<th>Country</th><th>Source</th></tr></thead><tbody>{ev_rows}</tbody></table>

{_sec("07", "Clostridium botulinum — Process-Control Failures")}
<p class="sec-caption">{len(Y["cbot"])} incidents: {cb_cap}.</p>
<table class="yr"><thead><tr><th>Date</th><th>Company</th><th>Product</th><th>Country</th><th>Source</th></tr></thead>
<tbody>{cb_rows}</tbody></table>

{_sec("08", "Top 25 Critical Incidents of the Year")}
<p class="sec-caption">Ranked by the monthly rule: outbreak-linked first, then <em>Clostridium botulinum</em>, then hazard severity and tier. One slot per incident and per outbreak event. The full register is on the <a href="{escape(dashboard_url)}" target="_blank" rel="noopener">dashboard</a>.</p>
<table class="top5"><thead><tr>
<th>#</th><th>Date</th><th>Pathogen</th><th>Company / Brand</th>
<th>Product</th><th>Reported Country / Territory &amp; Source</th>
</tr></thead><tbody>{top_html}</tbody></table>

{_sec("09", "Methodology")}
<div class="meth">
  <p><strong>Scope.</strong> Notices published by the monitored regulators for pathogens, biotoxins, mycotoxins, mold, foreign material, pests, chemical hazards and uninspected product. Allergen-only, labeling and quality notices are excluded. Source: the Recalls sheet of the AFTS register; pending and news items are never counted.</p>
  <p><strong>Incidents, not notices.</strong> Where one event produced several notices (a recall and its expansions, or one fiche per lot) they count as one incident. {_fmt(Y["notices"])} notices make {_fmt(total)} incidents. Outbreak figures count distinct events: an FDA recall and the CDC investigation page for the same outbreak are one event. In § 02 each incident and event is counted in the month of its first notice, so the months add up to the year.</p>
  <p><strong>Tier-1</strong> indicates an immediate public-health risk from a high-severity pathogenic or acute-toxin hazard: <em>Listeria monocytogenes</em>, <em>Salmonella</em>, STEC, <em>Campylobacter</em>, <em>Cronobacter</em>, <em>Vibrio vulnificus</em> and epidemic-cholera serogroups of <em>V. cholerae</em>, Hepatitis A, <em>Clostridium botulinum</em> and marine biotoxins. Chronic-exposure chemical hazards, including mycotoxins and heavy metals, are Tier 2 unless the notice documents an acute-risk threshold.</p>
  <p><strong>Country</strong> is reported as published by the source: for RASFF records it is generally the product's country of origin, for national notices the notifying regulator's jurisdiction. Country totals are a recall-publication signal, not a food-safety league table.</p>
  <p><strong>Point in time.</strong> Regulators publish and amend notices after a period closes. This edition reflects the register on {gen}; later editions supersede it.</p>
</div>

<div class="footer">
  <div class="fb">Advanced Food-Tech Solutions <em>·</em> AFTS</div>
  Food Process Engineering · Thermal Processing · Regulatory Compliance<br>
  advfood.tech · info@advfood.tech · Athens, Greece<br>
  Generated {gen}
</div>

</div></body></html>"""


def _trim(s: str, n: int) -> str:
    s = " ".join(s.split())
    return s if len(s) <= n else s[: n - 1].rstrip() + "…"


def italicise(p: str) -> str:
    return p


# ---------------------------------------------------------------------------
# Summary JSON
# ---------------------------------------------------------------------------

def summary_payload(Y: Dict[str, Any], closed: bool, site_url: str,
                    dashboard_url: str) -> Dict[str, Any]:
    s = Y["stats"]
    year = Y["year"]
    top10 = []
    for i, r in enumerate(Y["top"][:10], 1):
        _, canon = weekly.severity_score(r.get("Pathogen") or "")
        url = (r.get("URL") or "").strip()
        top10.append({
            "rank": i, "date": str(r.get("Date", ""))[:10], "pathogen": canon,
            "pathogen_raw": r.get("Pathogen", ""), "company": r.get("Company", ""),
            "brand": r.get("Brand", ""), "product": r.get("Product", ""),
            "country": r.get("Country", ""), "source": r.get("Source", ""),
            "tier": weekly.safe_int(r.get("Tier"), 3),
            "outbreak": weekly.safe_int(r.get("Outbreak"), 0), "url": url,
        })
    return {
        "year": year, "tag": f"{year}-Y", "closed": closed,
        "window_start": f"{year}-01-01", "window_end": f"{year}-12-31",
        "data_through": Y["last_date"],
        "stats": {"total": s["total"], "notices": Y["notices"], "tier1": s["tier1"],
                  "outbreaks": s["outbreaks"], "countries": Y["n_countries"],
                  "sources": Y["n_sources"],
                  "cbotulinum": len(Y["cbot"])},
        "leading_pathogen": {"name": s["top_pathogen"][0], "count": s["top_pathogen"][1]},
        "months": Y["months"],
        "hazards": Y["hazards"].most_common(10),
        "countries": Y["countries"].most_common(10),
        "sources": Y["sources"].most_common(10),
        "top10": top10,
        "report_url": f"{site_url}/{year}-Y.html",
        "dashboard_url": dashboard_url,
        "generated_utc": datetime.now(timezone.utc).isoformat(),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--year", type=int, default=date.today().year - 1)
    ap.add_argument("--xlsx", default=str(ROOT / "data" / "recalls.xlsx"))
    ap.add_argument("--output", default=None)
    ap.add_argument("--summary-json", default=None)
    ap.add_argument("--site-url", default="https://fsis.advfood.tech")
    ap.add_argument("--dashboard-url", default="https://www.advfood.tech/fsis-recalls")
    args = ap.parse_args()

    year = args.year
    closed = date(year, 12, 31) < date.today()
    rows = weekly.load_recalls(Path(args.xlsx))
    if not rows:
        log.error("No recalls loaded"); return 3
    Y = compute_year(rows, year)
    if not Y["rows"]:
        log.error("No rows dated %d", year); return 3

    out = Path(args.output) if args.output else ROOT / f"{year}-Y.html"
    is_rebuild = out.exists()
    html = build_html(Y, closed, is_rebuild, args.site_url, args.dashboard_url)
    from pipeline._gate import add_gate
    html = add_gate(html)
    out.write_text(html, encoding="utf-8")
    log.info("Yearly report: %s (%d bytes)", out, len(html))

    sj = Path(args.summary_json) if args.summary_json else \
        ROOT / "data" / f"yearly-summary-{year}.json"
    sj.parent.mkdir(parents=True, exist_ok=True)
    sj.write_text(json.dumps(summary_payload(Y, closed, args.site_url, args.dashboard_url),
                             ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    s = Y["stats"]
    log.info("Done | %d %s | incidents=%d notices=%d tier1=%d outbreaks=%d countries=%d "
             "sources=%d", year, "closed" if closed else "PREVIEW", s["total"], Y["notices"],
             s["tier1"], s["outbreaks"], Y["n_countries"], Y["n_sources"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
