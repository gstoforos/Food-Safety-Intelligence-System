# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-01 — the holes it measured, pinned.

THREE detector holes and ONE re-promotion hole, each with the live row that
found it. All four were found by the by-hand sweep of every Product and
Reason published in the last 26 hours, not by a "[needs cleanup: …]" stamp:
four of the eight defective rows of 2026-11-30 carried no stamp at all.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

from pipeline._language import (
    REASON_VERBATIM_SOURCES,
    product_needs_english,
    reason_needs_english,
)

ROOT = Path(__file__).resolve().parent.parent
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"


# ── HOLE 1. A LOT NUMBER IS NOT AN ENGLISH WORD ───────────────────────────
# 'soupe courge; lot s1020426' (fiche 24194, published 2026-11-30) is wholly
# French and was never stamped. "soupe" and "courge" were in no French list,
# AND "lot" is in _ENGLISH_PRODUCT_WORDS, so even once they were added the
# food-word rule would have been vetoed by the lot number — a token every
# RappelConso row carries, and French ("le lot") as readily as English.
def test_a_lot_number_does_not_make_a_french_product_read_as_english():
    assert product_needs_english("soupe courge; lot s1020426")
    assert product_needs_english("soupe courge")
    # The same shape with the other homographs _ENGLISH_HOMOGRAPHS names.
    assert product_needs_english("soupe courge, lots s1020426 et s1020427")


# ── HOLE 2. A KEPT ORIGINAL IN BRACKETS IS NOT AN UNTRANSLATED NAME ───────
# Subtracting "lot" alone over-fired on ONE correctly translated row in the
# register, measured over all 2,597 published Products:
#
#   'Black pudding, meat (boudin viande), unbranded — lot 627814, GTIN …'
#
# Its only word in either English vocabulary is "lot" (neither "black" nor
# "pudding" nor "meat" is listed), while "viande" is a French food word — so
# with the lot number discounted it looked exactly like the soupe row. House
# style is what tells them apart: the French sits INSIDE brackets, kept
# beside the English on purpose. The food-word rule now reads the
# unbracketed text.
@pytest.mark.parametrize("value", [
    "Black pudding, meat (boudin viande), unbranded — lot 627814, GTIN 3505870000343",
    "Garlic dry sausage (saucisson à l'ail)",
    "Frozen flat-leaf chopped parsley (persil coupe plat surgelé)",
])
def test_the_french_kept_in_brackets_is_not_flagged(value):
    assert not product_needs_english(value)


def test_a_bare_french_head_is_still_flagged_when_brackets_follow():
    """Stripping brackets must not hide French that is doing the describing."""
    assert product_needs_english("filet de hareng (conditionné sous-vide)")
    assert product_needs_english("tablette noisette caramélisées noir 85g")


# ── HOLE 2b. THE WORDS THAT WERE IN NO LIST ───────────────────────────────
@pytest.mark.parametrize("value", [
    "cacao en poudre fairtrade bio 125g",            # fiche 24200
    "soupe courge; lot s1020426",                    # fiche 24194
    "tablette noisette caramélisées noir 85g",       # fiche 24219
    "plaque à casser noisette caramélisées lait 2.5 kg",   # fiche 24221
    "tablette noisettes caramélisées lait 85",       # fiche 24218
])
def test_every_untranslated_product_of_2026_11_30_is_now_seen(value):
    assert product_needs_english(value)


# "cacao" and "noir" are English words in their own right and must NOT have
# been added — a cocoa or a noir in an English Product would start failing.
@pytest.mark.parametrize("value", [
    "Cocoa powder, FAIRTRADE organic, 125 g",
    "Dark chocolate bar with caramelised hazelnuts, 85 g",
    "Cacao nibs, 200 g",
    "Noir chocolate truffles",
])
def test_the_english_translations_pass(value):
    assert not product_needs_english(value)


# ── HOLE 3. THE HOUSE PREFIX IS NOT A TRANSLATION ─────────────────────────
# "Presence of" is written by the extractor. "presence" and "of" are both in
# REASON_ENGLISH_WORDS, so the two-English-word escape fired on every one of
# these and exempted a wholly French tail. Two of them had been published
# since September.
@pytest.mark.parametrize("value", [
    "Presence of corps étrangers d'origine minérale",          # fiche 24221
    "Presence of corps étranger d'origine minérale",           # fiche 24219
    "Presence of listéria monocytogenes",                      # fiche 24208
    "Presence of E. coli shiga toxinogène (stec)",             # 2026-09-24
    "Possible presence of E. coli shiga toxinogène (stec)",     # 2026-09-28
    "Presence of ochratoxine à un seuil supérieur à la réglementation",
])
def test_the_house_prefix_no_longer_exempts_a_french_reason(value):
    assert reason_needs_english(value)


@pytest.mark.parametrize("value", [
    "Presence of Listeria monocytogenes",
    "Presence of foreign bodies of mineral origin",
    "Presence of Shiga toxin-producing E. coli (STEC)",
    "Ochratoxin A levels above the authorised regulatory limits.",
    "Presence of a foreign body (metal fragment)",
    "Presence of ochratoxin at a level above the regulatory limit",
])
def test_the_english_reasons_this_pass_wrote_pass(value):
    assert not reason_needs_english(value)


# ── HOLE 3b. AN ACCENT-FREE HAZARD WORD STAYS NON-DECISIVE ────────────────
# The accented-hazard check runs BEFORE the English escape, so it had to be
# accent-bearing only. "salmonellose" in that set flagged two correctly
# English Reasons of 2026-08-28 that quote the French notice title.
# The two live rows, quoted exactly as the register holds them. Invented
# examples are no good here: a sentence this long with this many accents is
# caught by detect_language() before the new code is reached, so only the
# real values measure the right thing.
_PUMPKIN_SEED_REASON = (
    "Detection of Salmonella. Ministère de l'Agriculture, 'Cas groupés de "
    "salmonellose : retrait-rappel de graines de courge' (2026-09-04): 81 "
    "cases of one Salmonella Enteritidis strain isolated 3 May - 12 Aug 2026, "
    "pumpkin seeds from a Lot-et-Garonne processor; the notice cites this "
    "fiche (23359) and 23360 by URL.")


def test_a_quoted_french_notice_title_is_not_a_french_reason():
    assert not reason_needs_english(_PUMPKIN_SEED_REASON)
    assert not reason_needs_english(
        _PUMPKIN_SEED_REASON.replace("(23359) and 23360", "(23360) and 23359"))


def test_courge_in_a_reason_does_not_flag_the_reason():
    """The French food words added for Products are NOT read by the Reason
    detector — "graines de courge" sits inside the pumpkin-seed Reason."""
    assert "courge" in _PUMPKIN_SEED_REASON
    assert not reason_needs_english(_PUMPKIN_SEED_REASON)


# ── THE REGISTER ITSELF ───────────────────────────────────────────────────
def _rows(sheet):
    import openpyxl
    if not XLSX.exists():                                   # pragma: no cover
        pytest.skip("no workbook")
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    rows = list(wb[sheet].values)
    hdr = [str(h) for h in rows[0]]
    out = [dict(zip(hdr, r)) for r in rows[1:] if any(r)]
    wb.close()
    return out


def test_no_published_product_or_reason_is_left_in_french():
    """The sharpened detectors, run over the live register."""
    bad = []
    for r in _rows("Recalls"):
        p = str(r.get("Product") or "")
        if p.strip() and product_needs_english(p):
            bad.append(("Product", str(r.get("Date"))[:10], p[:80]))
        if str(r.get("Source") or "") in REASON_VERBATIM_SOURCES:
            continue
        s = str(r.get("Reason") or "")
        if s.strip() and reason_needs_english(s):
            bad.append(("Reason", str(r.get("Date"))[:10], s[:80]))
    assert bad == [], bad[:10]


def test_no_live_row_carries_a_cleanup_stamp_at_all():
    """A stamp nobody clears is a standing excuse: the English-names test
    excuses a stamped row, so a stamp left on a repaired row — or on a RASFF
    row whose Reason the house rule forbids translating — exempts it for
    ever. Three of those RASFF stamps were cleared on 2026-12-01 with the
    reason written in; none of the three rows was otherwise touched."""
    live = [r for r in _rows("Recalls")
            if re.search(r"\[needs cleanup:", str(r.get("Notes") or ""))]
    assert live == [], [(str(r.get("Date"))[:10], str(r.get("Product"))[:60])
                        for r in live[:10]]


def test_this_pass_wrote_no_stamp_shaped_text_into_the_data():
    """A marker quoted in prose IS a marker to every scanner that reads the
    column — the prompt-example-copied-into-data defect, in reverse."""
    body = (ROOT / "tools" / "repair_2026_12_01.py").read_text(encoding="utf-8")
    written = re.findall(r"\[needs cleanup:[^\]\n]*\]", body)
    allowed = {"[needs cleanup: Product not in English]",
               "[needs cleanup: Reason not in English]",
               "[needs cleanup: Company/Brand not in English]"}
    assert set(written) <= allowed, (
        f"repair script writes a stamp-shaped string into Notes: {written}")


def test_the_reference_code_product_is_gone():
    """Fiche 24223 published its 'Noms des modèles ou références' field."""
    for r in _rows("Recalls"):
        if "24223" in str(r.get("URL") or ""):
            p = str(r.get("Product") or "")
            assert "Goat Meat Smoked" in p, p
            assert not re.match(r"(?i)^\s*item\s*n", p), p
            return
    pytest.skip("fiche 24223 not in Recalls")


def test_the_recall_the_url_agent_threw_away_is_published():
    """Fiche 24220 — rejected as 'URL does not match the specific recall
    page' while its three sibling fiches published from the same scrape."""
    urls = [str(r.get("URL") or "") for r in _rows("Recalls")]
    for n in ("24218", "24219", "24220", "24221"):
        assert any(n in u for u in urls), f"fiche {n} missing from Recalls"


# ── HOLE 4. AN OPERATOR'S REMOVAL IS NOT A REPAIRABLE FIELD DEFECT ────────
# ANSA (MD) .../atentie-rechemare-de-produs.html-6 was removed from Recalls
# by review 2026-11-29d and the archive row stamped UPHELD. On 2026-11-30
# merge_master's CATCH-ALL "repairable defect" exception re-promoted it,
# because nothing in the removal note said "superseded" and the row passed
# the publish gate — so code undid an operator's review and the register
# both published and rejected one URL.
def test_merge_master_vetoes_re_promotion_over_a_removal_review():
    body = (ROOT / "pipeline" / "merge_master.py").read_text(encoding="utf-8")
    body = "\n".join(l for l in body.splitlines()
                     if not l.strip().startswith("#"))
    assert "removed from recalls" in body.lower(), (
        "pipeline/merge_master.py has no veto on an archive verdict that "
        "records an operator REMOVAL review. Without it the catch-all "
        "'repairable defect' exception re-opens any URL a dated review "
        "removed from Recalls — the ANSA (MD) row of 2026-11-30.")
    assert "this rejection stands" in body.lower()
    # The veto must sit beside the duplicate veto, i.e. it must be able to
    # clear a flag the exceptions above have already set.
    assert re.search(r"_repromote_ok\s*=\s*False", body)


def test_the_duplicate_veto_is_still_there():
    """The new veto must not have replaced the one it sits beside."""
    body = (ROOT / "pipeline" / "merge_master.py").read_text(encoding="utf-8")
    assert "duplicate_of_published_recall" in body


def test_the_contradiction_is_annotated_rather_than_silently_decided():
    """Which ANSA copy wins is George's call; the register must say so."""
    hits = [r for r in _rows("Weekly_Rejected")
            if "atentie-rechemare-de-produs.html-6" in str(r.get("URL") or "")]
    if not hits:                                            # pragma: no cover
        pytest.skip("the ANSA archive row is not on this workbook")
    for r in hits:
        text = " ".join(str(r.get(c) or "") for c in
                        ("RejectionReason", "Notes", "Reason")).lower()
        assert ("unresolved contradiction" in text
                or "superseded" in text), str(r.get("RejectionReason"))[:160]
