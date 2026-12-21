# -*- coding: utf-8 -*-
"""Morning fix 2026-12-21 — two defects, both held here.

1. A SEVEN-DAY WEEK BILLED AS THIRTY-THREE DAYS
-----------------------------------------------
docs/2026-W51.html shipped at 04:27 UTC on 21 December with the period
header "18 Nov - 20 Dec 2026 - 33 days", bridge_edition true in
docs/data/weekly-summary-latest.json, span_days 33 and delta_per_day_pct
-77. W51 is Mon 14 - Sun 20 December. The 11:00 subscriber email reads that
JSON and does not check the week.

No row was wrong. _display_window() widened the ISO rule window to the span
of the rows filter_week() gave it, and one of W51's 66 rows was a
Ruokavirasto notice dated 2026-11-18 — correctly dated by the 2026-12-20
pass, and correctly still stamped report_week W51, because the sticky stamp
exists precisely to attribute a LATE-ARRIVING row to the report that first
published it.

The widening was written for the 10-day bridge (28 Aug - 6 Sep 2026), the
one week that really is wider than its rule window. It now applies only to
BRIDGE_WEEK_END. Under ISO the period is Monday through Sunday; a row
outside it is a late arrival, not a wider report.

2. A PUBLISHED PRODUCT IN TWO LANGUAGES AT ONCE
------------------------------------------------
Four Recalls rows carried a RASFF subject as

    <national text>////<English text>

in the published Product field — the newest live since 18 December
(RASFF 2026.11294, Polish). split_bilingual() refused the split because it
required looks_non_english() on the discarded half, and detect_language()
needs two function-word hits from a fixed per-language list that Polish and
Italian subjects clear only by luck. product_needs_english() missed the same
four for the same reason, so the deterministic gates never stamped
"[needs cleanup: Product not in English]" and the Morning Fix — which reads
what is stamped — never saw them.

A run of four or more slashes is now a language boundary on its own. The
2026-08-04 audit that added the language test was about "; " and a single
"/", both of which are LIST separators in real product designations; a
quadruple slash is a separator in no list in this corpus.
"""
from __future__ import annotations

import importlib.util
import json
import re
import sys
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pipeline._language import (  # noqa: E402
    product_needs_english, split_bilingual,
)

RECALLS = ROOT / "docs" / "data" / "recalls.json"
WEEKLY_INDEX = ROOT / "docs" / "data" / "weekly-index.json"
WEEKLY_LATEST = ROOT / "docs" / "data" / "weekly-summary-latest.json"

DIVIDER = re.compile(r"/{4,}")


def _weekly_builder():
    path = ROOT / "docs" / "build_weekly_report_afts.py"
    spec = importlib.util.spec_from_file_location("_wk_1221", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ── 1. the weekly period header ───────────────────────────────────────────

def test_a_late_arriving_row_does_not_widen_an_iso_week():
    """The exact W51 shape: one row dated 32 days before the week."""
    b = _weekly_builder()
    rows = [dict(Date=d, report_week="W51") for d in
            ("2026-11-18", "2026-12-14", "2026-12-16", "2026-12-18")]
    assert b._display_window(date(2026, 12, 20), rows) == (
        date(2026, 12, 14), date(2026, 12, 20))


@pytest.mark.parametrize("week_end", [
    date(2026, 9, 13), date(2026, 11, 22), date(2026, 12, 13),
    date(2026, 12, 20), date(2026, 12, 27),
])
def test_every_iso_week_but_the_bridge_is_exactly_seven_days(week_end):
    b = _weekly_builder()
    # A row far before the week and a row far after it: neither may move the
    # header off the ISO Monday-to-Sunday window.
    rows = [dict(Date="2026-01-05", report_week="X"),
            dict(Date=week_end.isoformat(), report_week="X"),
            dict(Date="2026-12-31", report_week="X")]
    ws, we = b._display_window(week_end, rows)
    assert (ws, we) == (week_end - __import__("datetime").timedelta(days=6),
                        week_end)
    assert (we - ws).days + 1 == 7


def test_the_ten_day_bridge_keeps_its_widening():
    """2026-W36 is the one week that is genuinely wider than its rule."""
    b = _weekly_builder()
    assert b.BRIDGE_WEEK_END == date(2026, 9, 6)
    rows = [dict(Date=d, report_week="W36") for d in
            ("2026-08-28", "2026-08-29", "2026-08-31", "2026-09-03",
             "2026-09-06")]
    assert b._display_window(date(2026, 9, 6), rows) == (
        date(2026, 8, 28), date(2026, 9, 6))


def _span(entry) -> int:
    ws = date.fromisoformat(entry["week_start"])
    we = date.fromisoformat(entry["week_end"])
    return (we - ws).days + 1


@pytest.mark.skipif(not WEEKLY_INDEX.exists(), reason="no weekly-index.json")
def test_no_shipped_week_but_the_bridge_spans_more_than_seven_days():
    bridge = {"2026-W36.html"}
    bad = [(e["filename"], e["week_start"], e["week_end"], _span(e))
           for e in json.loads(WEEKLY_INDEX.read_text(encoding="utf-8"))
           if e["filename"] not in bridge and _span(e) > 7]
    assert not bad, (
        "weekly-index.json entries wider than their week — a late-arriving "
        f"row has stretched the period header: {bad}")


@pytest.mark.skipif(not WEEKLY_LATEST.exists(), reason="no weekly-summary-latest")
def test_the_mailers_summary_is_not_a_bridge_edition():
    """The 11:00 subscriber email prints span_days and the per-day delta."""
    s = json.loads(WEEKLY_LATEST.read_text(encoding="utf-8"))
    if s.get("filename") == "2026-W36.html":
        return
    assert s.get("span_days") == 7, (
        f"weekly-summary-latest.json says span_days={s.get('span_days')} for "
        f"{s.get('filename')} ({s.get('week_start')} .. {s.get('week_end')}) "
        f"— the subscriber email prints this")
    assert not s.get("bridge_edition")
    assert s.get("delta_per_day_pct") in (None, 0), (
        "delta_per_day_pct is only meaningful when the two windows differ in "
        "length; a seven-day week compared with a seven-day week must leave "
        "it unset so the mailer uses delta_pct")


# ── 2. the bilingual Product ──────────────────────────────────────────────

BILINGUAL = [
    ("Obecność bakterii Salmonella z grupy O:8 (C2-C3) w próbkach skórek z "
     "szyjek drobiowych////Presence of Salmonella bacteria from group O:8 "
     "(C2-C3) in poultry meat cuts; country of origin: Poland",
     "Presence of Salmonella bacteria from group O:8 (C2-C3) in poultry meat "
     "cuts; country of origin: Poland"),
    ("przekroczenie NDP zwartości ochratoksyny A w rodzynkach "
     "suszonych////exceedance of the maximum permitted level (MPL) for "
     "ochratoxin A in dried raisins; country of origin: Uzbekistan",
     "exceedance of the maximum permitted level (MPL) for ochratoxin A in "
     "dried raisins; country of origin: Uzbekistan"),
    ("Possibile contaminazione fungina in integratore alimentare destinato a "
     "soggetti in età pediatrica////Possible fungal contamination in a food "
     "supplement for pediatric subjects",
     "Possible fungal contamination in a food supplement for pediatric "
     "subjects"),
    ("ocratossina A oltre i limiti in fichi bianchi secchi/////Ochratoxin A "
     "levels exceeding limits in dried white figs",
     "Ochratoxin A levels exceeding limits in dried white figs"),
]


@pytest.mark.parametrize("raw,english", BILINGUAL)
def test_a_four_slash_run_is_a_language_boundary(raw, english):
    assert split_bilingual(raw) == english


@pytest.mark.parametrize("raw,_english", BILINGUAL)
def test_the_detector_sees_a_dual_language_product(raw, _english):
    assert product_needs_english(raw)


@pytest.mark.parametrize("text", [
    # The five designations the 2026-08-04 audit measured. A list is not a
    # language boundary and must still survive whole.
    "merguez; chair farce; farce à tomate; chipolatas; chipolatas aux herbes",
    "Hellas Meze Golden Smoked Whole Herring, vacuum-packaged; production date",
    "Salame Nostrano (~800g; lot L6CCTD)",
    "Van Lang Foods Bacon, Egg and Cheese Biscuit Sandwich 4.5 oz., item "
    "number #332203, 50 count case, GTIN 00813945024945.",
    "Pistachio cream / hazelnut cream, 190 g jars",
])
def test_a_list_separator_is_still_not_a_language_boundary(text):
    assert split_bilingual(text) is None


@pytest.mark.skipif(not RECALLS.exists(), reason="no recalls.json")
def test_no_published_field_carries_a_dual_language_divider():
    bad = []
    for row in json.loads(RECALLS.read_text(encoding="utf-8")):
        for field in ("Product", "Company", "Brand", "Reason", "Pathogen"):
            value = str(row.get(field) or "")
            m = DIVIDER.search(value)
            if not m:
                continue
            left, right = value[:m.start()].strip(), value[m.end():].strip()
            if len(left) >= 20 and len(right) >= 20:
                bad.append((row.get("URL"), field, value[:90]))
    assert not bad, (
        "published rows carry a regulator's national text and its English "
        f"text in one field: {bad}")


# ── 3. the "<field> is empty" family in the re-promotion guard ────────────
#
# merge_master.REPAIRABLE_DEFECTS decides whether a row archived on a FIELD
# defect may be re-promoted once the field is repaired. Publish-gate rule 4
# writes six of those verdicts from one f-string over a loop variable:
#
#     for field in ("Company", "Product", "Class", "Date", "Source", "URL"):
#         problems.append(f"{field} is empty")
#
# and the tuple listed only "company is empty" (plus pathogen and reason,
# which rules 1 and 3 emit as literals). So an archived row whose stated
# defect was "Date is empty" could never come back, however thoroughly the
# Date was repaired. promote_gate_passing learned the same lesson on
# SUPERSEDE_IF on 2026-09-30 and replaced its subset with a regex over the
# gate's own field list; that fix never reached this tuple.
#
# tests/test_every_field_defect_is_repairable.py cannot hold this: it reads
# the gate's messages as literals off the source, and an f-string over a
# loop variable is not a literal. So the family is pinned here, by building
# a row that actually trips each message.

_GUARD_FIELDS = ("Company", "Product", "Class", "Date", "Source", "URL")


def _repairable_phrases() -> tuple:
    import ast as _ast
    tree = _ast.parse((ROOT / "pipeline" / "merge_master.py")
                      .read_text(encoding="utf-8"))
    for node in _ast.walk(tree):
        if (isinstance(node, _ast.Assign)
                and any(isinstance(t, _ast.Name) and t.id == "REPAIRABLE_DEFECTS"
                        for t in node.targets)
                and isinstance(node.value, (_ast.Tuple, _ast.List))):
            return tuple(el.value for el in node.value.elts
                         if isinstance(el, _ast.Constant)
                         and isinstance(el.value, str))
    raise AssertionError("REPAIRABLE_DEFECTS not found as a literal tuple in "
                         "pipeline/merge_master.py")


@pytest.mark.parametrize("field", _GUARD_FIELDS)
def test_every_empty_field_verdict_can_be_repaired(field):
    """The gate's own message for each field, matched by the guard's list."""
    from pipeline._publish_gate import publish_blockers

    row = {
        "Date": "2026-12-19", "Source": "FDA", "Company": "Example Foods Inc.",
        "Brand": "Example", "Product": "Example product, 400 g",
        "Pathogen": "Listeria monocytogenes",
        "Reason": "Potential contamination with Listeria monocytogenes.",
        "Class": "Recall", "Country": "United States",
        "Region": "North America", "Tier": 1, "Outbreak": 0,
        "URL": "https://www.fda.gov/safety/recalls-market-withdrawals-safety-"
               "alerts/example-foods-inc-recalls-example-product",
        "Notes": "",
    }
    row[field] = ""
    verdict = f"{field} is empty"
    assert verdict in publish_blockers(row), (
        f"publish_blockers no longer emits {verdict!r} — if rule 4's field "
        f"list changed, _GUARD_FIELDS and merge_master.REPAIRABLE_DEFECTS "
        f"must follow it")
    phrases = _repairable_phrases()
    assert any(p in verdict.lower() for p in phrases), (
        f"the publish gate archives a row with {verdict!r}, but "
        f"merge_master.REPAIRABLE_DEFECTS has no phrase that matches it, so "
        f"the row can NEVER be re-promoted once the field is repaired. "
        f"Rule 4 emits this message for every field in {_GUARD_FIELDS}; the "
        f"tuple must cover the family, as "
        f"promote_gate_passing._FIELD_EMPTY does.")


def test_the_two_empty_field_lists_cover_the_same_fields():
    """REPAIRABLE_DEFECTS and promote_gate_passing._FIELD_EMPTY move together."""
    import re as _re
    src = (ROOT / "pipeline" / "promote_gate_passing.py").read_text(
        encoding="utf-8")
    m = _re.search(r"_FIELD_EMPTY\s*=\s*_re\.compile\(\s*"
                   r"r\"\\b\(\?:([a-z|]+)\)\"", src)
    assert m, ("promote_gate_passing._FIELD_EMPTY is no longer a regex over a "
               "pipe-separated field list — this check must follow it")
    regex_fields = set(m.group(1).split("|"))
    tuple_fields = {p[:-len(" is empty")] for p in _repairable_phrases()
                    if p.endswith(" is empty")}
    assert regex_fields == tuple_fields, (
        "the field a row may be RE-PROMOTED on (merge_master."
        "REPAIRABLE_DEFECTS) and the field whose archive copy is then marked "
        "SUPERSEDED (promote_gate_passing._FIELD_EMPTY) disagree:\n"
        f"  only in the regex: {sorted(regex_fields - tuple_fields)}\n"
        f"  only in the tuple: {sorted(tuple_fields - regex_fields)}")
