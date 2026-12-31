# -*- coding: utf-8 -*-
"""What the morning fix of 2026-12-31 repaired, held against regression.

Three things, each one a defect that was live on main this morning:

  1. FOUR FRENCH ROWS published untranslated (fiches 24533, 24519, 24524,
     24509). All fourteen tests failing on main were the language and
     cleanup-stamp guards firing on these four rows and their Weekly_Review
     copies. The existing guards cover three of them; the fourth, fiche
     24509, carried NO product stamp at all, because its published Product
     was the fiche's reference field ("label rouge 2 tranches") rather than
     a French food name, and no language guard can see that. It is pinned
     here by value.

  2. ONE FSAI ALERT IN THE REGISTER SEVEN TIMES UNDER TWO DEDUP KEYS, split
     by "%28" against a literal "(".

  3. A PERCENT-DECODE THAT MUST STAY NARROW: decoding the structural
     escapes would collapse genuinely different recalls.
"""
from __future__ import annotations

import re
from pathlib import Path

import openpyxl
import pytest

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"

LIVE_SHEETS = ("Recalls", "Weekly_Review", "Pending")

#: fiche key -> (expected Product, a word the Reason must contain in English)
REPAIRED = {
    "24533": "Artisanal fish soup",
    "24519": "Pork forcemeat quenelles",
    "24524": "Herring salad",
    "24509": "Smoked Atlantic salmon",
}

_STAMP = re.compile(r"\[needs cleanup:[^\]]*\]")


def _rows(sheet):
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    try:
        if sheet not in wb.sheetnames:
            return []
        ws = wb[sheet]
        vals = list(ws.values)
        if not vals:
            return []
        hdr = [str(h) for h in vals[0]]
        return [dict(zip(hdr, r)) for r in vals[1:]]
    finally:
        wb.close()


@pytest.mark.parametrize("fiche,expected", sorted(REPAIRED.items()))
def test_the_four_french_rows_are_published_in_english(fiche, expected):
    """Each repaired fiche names its food in English wherever it is live."""
    seen = 0
    for sheet in LIVE_SHEETS:
        for row in _rows(sheet):
            if f"/fiche-rappel/{fiche}/" not in str(row.get("URL") or "").lower():
                continue
            seen += 1
            product = str(row.get("Product") or "")
            assert product.startswith(expected), (
                f"{sheet}: fiche {fiche} Product is {product!r}, "
                f"expected it to start with {expected!r}")
            notes = str(row.get("Notes") or "")
            assert "[original product:" in notes, (
                f"{sheet}: fiche {fiche} lost the regulator's own wording — "
                f"a translation must keep it in Notes as [original product: …]")
    assert seen, f"fiche {fiche} is in no live sheet: the pin cannot protect it"


def test_fiche_24509_product_is_not_the_reference_field():
    """The one the language detector could never see.

    "label rouge 2 tranches" is the fiche's `modeles_ou_references` value: a
    quality mark and a slice count, no food. It carried no cleanup stamp, so
    only a by-hand read found it. If the scraper's walk-on guard is ever
    loosened to catch this shape, this test is what proves it worked.
    """
    for sheet in LIVE_SHEETS:
        for row in _rows(sheet):
            product = str(row.get("Product") or "").strip().lower()
            assert product != "label rouge 2 tranches", (
                f"{sheet}: the fiche reference field is published as the "
                f"Product again")


def test_no_live_row_carries_a_cleanup_stamp():
    bad = [(s, str(r.get("Date")), str(r.get("Product"))[:60])
           for s in LIVE_SHEETS for r in _rows(s)
           if _STAMP.search(str(r.get("Notes") or ""))]
    assert not bad, bad


# ── the dedup key ───────────────────────────────────────────────────────
def test_percent_escaped_punctuation_is_one_dedup_key():
    from pipeline.merge_master import _normalize_url_for_dedup as norm
    escaped = ("https://www.fsai.ie/News-and-Alerts/Food-Alerts/"
               "Recall-of-EL-AVION-Pink-Pepper-%28Botes-gigantes-pim")
    literal = ("https://www.fsai.ie/news-and-alerts/food-alerts/"
               "recall-of-el-avion-pink-pepper-(botes-gigantes-pim")
    assert norm(escaped) == norm(literal), (
        "FSAI alert 2026.74 reached the register seven times because these "
        "two addresses for one page keyed differently")
    assert "%28" not in norm(escaped)


@pytest.mark.parametrize("escape", ["%2F", "%3F", "%23", "%26", "%3D", "%25"])
def test_structural_escapes_are_never_decoded(escape):
    """Decoding these would fold a path or query boundary into the key."""
    from pipeline.merge_master import _normalize_url_for_dedup as norm
    key = norm(f"https://example.gov/alerts/a{escape}b")
    assert escape.lower() in key, (
        f"{escape} was decoded; two different recalls can now collapse")


def test_multibyte_escapes_are_left_alone():
    from pipeline.merge_master import _normalize_url_for_dedup as norm
    assert "%c3%a9" in norm("https://example.gov/alerts/caf%C3%A9")


def test_the_fsai_alert_is_published_exactly_once():
    """One alert, one published row — whichever address a copy carries."""
    from pipeline.merge_master import _normalize_url_for_dedup as norm
    key = norm("https://www.fsai.ie/news-and-alerts/food-alerts/"
               "recall-of-el-avion-pink-pepper-(botes-gigantes-pim")
    published = [r for r in _rows("Recalls")
                 if norm(str(r.get("URL") or "")) == key]
    assert len(published) == 1, (
        f"FSAI alert 2026.74 is in Recalls {len(published)} times")
    pending = [r for r in _rows("Pending")
               if norm(str(r.get("URL") or "")) == key]
    assert not pending, (
        "the duplicate of a published alert is back in Pending, where it "
        "will be reported as 'Company is empty' every morning and can never "
        "pass: FSAI's page names no recalling firm")


def test_every_rejection_of_a_published_recall_is_marked_superseded():
    """Append-only: the rejection stands, but it must say which row won."""
    from pipeline.merge_master import _normalize_url_for_dedup as norm
    published = {norm(str(r.get("URL") or ""))
                 for r in _rows("Recalls") if r.get("URL")}
    pinned = {
        norm("https://www.fsai.ie/news-and-alerts/food-alerts/"
             "recall-of-el-avion-pink-pepper-(botes-gigantes-pim"),
        norm("https://www.salute.gov.it/new/sites/default/files/external_data/"
             "avvisi_sicurezza_alimentare/Cartello%20di%20richiamo%20"
             "confettura%20extra%20di%20zucchine%2C%20limone%20e%20"
             "menta_1796216571.pdf"),
    }
    assert pinned <= published, (
        "the two recalls this test is about are no longer published; "
        "re-read the pass before relaxing it")
    bad = []
    for sheet in ("Rejected", "Weekly_Rejected"):
        for i, row in enumerate(_rows(sheet), start=2):
            key = norm(str(row.get("URL") or ""))
            if key in pinned and "SUPERSEDED" not in str(row.get("Notes") or ""):
                bad.append((sheet, i, key[-44:]))
    assert not bad, bad
