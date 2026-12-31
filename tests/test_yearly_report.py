"""The yearly report and its marketing PDF (2026-12-30).

The yearly edition must say exactly what the monthly editions say about
each month, count outbreak events the way count_events does, count
countries without counting blocs or "unknown", and be built and committed
by the workflows on the January runs.
"""
from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
sys.path.insert(0, str(DOCS))
if str(ROOT) not in sys.path:
    sys.path.append(str(ROOT))

import build_yearly_report_afts as Yb  # noqa: E402

XLSX = DOCS / "data" / "recalls.xlsx"


def test_country_parts_drops_blocs_and_splits_pairs():
    assert Yb.country_parts("European Union") == []
    assert Yb.country_parts("Multiple EU/EEA + UK") == []
    assert Yb.country_parts("unknown origin") == []
    assert Yb.country_parts("Unknown") == []
    assert Yb.country_parts("Belgium / France") == ["Belgium", "France"]
    assert Yb.country_parts("Belgium, Netherlands") == ["Belgium", "Netherlands"]
    assert Yb.country_parts("Kenya / Comesa") == ["Kenya"]
    assert Yb.country_parts("United Kingdom (Northern Ireland)") == ["United Kingdom"]
    assert Yb.country_parts("Korea, South") == ["South Korea"]


@pytest.fixture(scope="module")
def year():
    if not XLSX.exists():                                  # pragma: no cover
        pytest.skip("no register in this checkout")
    rows = Yb.weekly.load_recalls(XLSX)
    yrs = sorted({str(r.get("Date"))[:4] for r in rows if r.get("Date")})
    return Yb.compute_year(rows, int(yrs[-1])), rows


def test_months_add_up_to_the_year(year):
    Y, _ = year
    s = Y["stats"]
    for k in ("total", "tier1", "outbreaks"):
        assert sum(m[k] for m in Y["months"]) == s[k], k
    assert sum(m["notices"] for m in Y["months"]) == Y["notices"]


def test_edition_columns_are_the_monthly_editions(year):
    Y, rows = year
    for m in Y["months"]:
        mo = int(m["month"][-2:])
        a, b = Yb.M.month_bounds(Y["year"], mo)
        ms = Yb.M.compute_month_stats(Yb.M.filter_month(rows, a, b), [])
        assert (m["edition_total"], m["edition_tier1"], m["edition_outbreaks"]) == \
            (ms["total"], ms["tier1"], ms["outbreaks"])


def test_every_double_count_is_named(year):
    """Editions minus the year table = exactly the carry-overs listed."""
    Y, _ = year
    extra_inc = sum(m["edition_total"] - m["total"] for m in Y["months"])
    extra_ob = sum(m["edition_outbreaks"] - m["outbreaks"] for m in Y["months"])
    named_inc = sum(len(c["again"]) for c in Y["carry_overs"] if c["kind"] == "incident")
    named_ob = sum(1 for c in Y["carry_overs"] if c["kind"] == "outbreak")
    assert extra_inc == named_inc and extra_ob == named_ob


def test_outbreak_list_matches_count_events(year):
    Y, _ = year
    from pipeline._outbreak_id import count_events
    assert len(Y["events"]) == count_events(Y["rows"]) == Y["stats"]["outbreaks"]


def test_headline_and_tables_agree(year):
    Y, _ = year
    s = Y["stats"]
    assert sum(Y["hazards"].values()) <= s["total"]
    assert Y["hazards"].most_common(1)[0] == tuple(s["top_pathogen"])
    assert sum(Y["countries"].values()) == len(Y["dist"]) == s["total"]
    assert len(Y["top"]) <= 25
    assert Y["n_countries"] <= len(Y["countries"])


def test_html_and_marketing_pdf(year, tmp_path):
    Y, _ = year
    closed = date(Y["year"], 12, 31) < date.today()
    html = Yb.build_html(Y, closed, False, "https://fsis.advfood.tech",
                         "https://www.advfood.tech/fsis-recalls")
    s = Y["stats"]
    assert f"{s['total']:,}" in html and f"{s['tier1']:,}" in html
    if not closed:
        assert "PREVIEW" in html
    summary = Yb.summary_payload(Y, closed, "https://fsis.advfood.tech",
                                 "https://www.advfood.tech/fsis-recalls")
    json.dumps(summary, default=str)
    sp = tmp_path / "s.json"
    sp.write_text(json.dumps(summary, default=str), encoding="utf-8")
    from pipeline.build_yearly_marketing import render_yearly_marketing_pdf
    out = tmp_path / "y.pdf"
    render_yearly_marketing_pdf(str(out), json.loads(sp.read_text()))
    from pypdf import PdfReader
    assert len(PdfReader(str(out)).pages) == 2


@pytest.mark.parametrize("wf", ["afts-monthly-report.yml", "monthly-updates-check.yml"])
def test_workflows_build_and_commit_the_year(wf):
    text = (ROOT / ".github" / "workflows" / wf).read_text()
    assert "docs/build_yearly_report_afts.py" in text
    assert "pipeline.build_yearly_marketing" in text
    for p in ("docs/20*-Y.html", "docs/marketing/20*-annual-marketing.pdf",
              "docs/data/yearly-summary-20*.json"):
        assert p in text
