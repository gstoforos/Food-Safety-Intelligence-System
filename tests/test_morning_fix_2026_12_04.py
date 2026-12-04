"""Morning fix pass 2026-12-04 — two gates that could not read their input.

WHAT WAS WRONG
==============

1. THE PROVENANCE CHECK JUDGED A JAPANESE PAGE BY AN ENGLISH WORD
-----------------------------------------------------------------
``pipeline/_provenance.anchors_for`` collected name tokens with
``[A-Za-zÀ-ÿ]{5,}`` — Latin letters only. A CAA (JP) row has Company,
Brand and Product in Japanese, so the three fields that name the recall
yielded nothing, the Pathogen fallback fired, and the page was tested for
the English word "pesticide". recall.caa.go.jp writes 農薬. check() then
returned a confident negative:

    page does not mention any of ['pesticide'] — the cited URL describes
    something other than this row

against the regulator's own per-recall URL. Measured on the register that
morning: five CAA (JP) rows carried that verdict, all five wrong. Two were
live pesticide-residue recalls held out of the register —

    00000036235  かんしょ（サツマイモ）  cyflumetofen 0.08 ppm (limit 0.01)
    00000036236  しゅんぎく            malathion   0.03 ppm (limit 0.01)

— plus their two Weekly_Rejected copies and Weekly_Rejected 1193 of
2026-12-01.

2. THE LANGUAGE DETECTOR HAD NO WORD FOR A TRAY OR FOR ASH
-----------------------------------------------------------
Two Products published 2026-12-03 scored as already-English with no hit in
any list in ``pipeline/_language``:

    'roulade pistache fe barquette sous atmosphère protectrice'  fiche 24235
    'buchette cendree 150gr'                                     fiche 24255

The second carried no "needs cleanup" stamp at all, so no gate and no test
in the suite could see it. The by-hand read of every Product published in
the last 26 h found it — the sixth consecutive morning on which that sweep
caught what the gates did not.
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pipeline._language import product_needs_english          # noqa: E402
from pipeline._provenance import _norm, anchors_for           # noqa: E402

RECALLS = ROOT / "docs" / "data" / "recalls.json"


def _rows():
    return json.loads(RECALLS.read_text(encoding="utf-8"))


# ── 1. the provenance check reads the script the regulator wrote in ────────

#: The three rows as the CAA collector left them, trimmed to the fields
#: anchors_for reads. Reason/URL are kept so the fixture reads as a row.
CAA_ROWS = [
    {
        "Source": "CAA (JP)",
        "Company": "茨城旭村農協",
        "Brand": "茨城旭村農協",
        "Product": "ほうれんそう（生産者 ㈱LUSH GOLD）",
        "Pathogen": "Pesticide",
        "URL": "https://www.recall.caa.go.jp/result/detail.php"
               "?rcl=00000036234&screenkbn=01",
    },
    {
        "Source": "CAA (JP)",
        "Company": "富士伊豆農協（富士市農産物直売所）",
        "Brand": "富士伊豆農協（富士市農産物直売所）",
        "Product": "かんしょ（サツマイモ）",
        "Pathogen": "Pesticide",
        "URL": "https://www.recall.caa.go.jp/result/detail.php"
               "?rcl=00000036235&screenkbn=01",
    },
    {
        "Source": "CAA (JP)",
        "Company": "ふくしま未来農協",
        "Brand": "ふくしま未来農協",
        "Product": "しゅんぎく",
        "Pathogen": "Pesticide",
        "URL": "https://www.recall.caa.go.jp/result/detail.php"
               "?rcl=00000036236&screenkbn=01",
    },
]


@pytest.mark.parametrize("row", CAA_ROWS,
                         ids=["36234", "36235", "36236"])
def test_a_japanese_row_anchors_on_its_own_japanese_name(row):
    """The anchors are the firm and the food, not the English hazard word."""
    anchors = anchors_for(row)
    assert anchors, "a row with a Japanese name must still yield anchors"
    assert "pesticide" not in anchors, (
        "the Pathogen fallback fired even though the row names a firm and a "
        f"food: {anchors}")


def test_the_japanese_anchors_match_the_page_as_the_check_reads_it():
    """check() compares _norm(anchor) against _norm(page_text).

    _norm() runs NFKD and drops combining characters, which strips the
    dakuten from ぎ. That is only safe because BOTH sides go through it:
    the anchor and the page decompose the same way. If the page text were
    ever compared raw, しゅんぎく would never match its own notice.
    """
    page = _norm("商品名 しゅんぎく 農薬成分マラチオン0.03ppmを検出（基準値：0.01ppm）")
    anchors = anchors_for(CAA_ROWS[2])
    assert any(a in page for a in anchors), (anchors, page)


def test_a_latin_name_still_anchors_as_before():
    """The Latin path is untouched — no row that passes today starts failing."""
    row = {"Company": "Fromageries Terres d'Or", "Brand": "Top Budget",
           "Product": "Grated Emmental cheese, 200 g", "Pathogen": "Foreign material"}
    assert "fromageries" in anchors_for(row)
    assert "pesticide" not in anchors_for(row)


def test_the_regulators_own_wording_is_an_anchor_when_the_row_was_translated():
    """A translated row keeps "[original product: …]" in Notes. On a Greek or
    Japanese notice that string is what the page actually contains, so it is
    the only anchor that can corroborate the row."""
    row = {
        "Source": "CAA (JP)",
        "Company": "Higa Seicha",
        "Brand": "Higa Seicha",
        "Product": "Spring turmeric and purple turmeric powder, 100 g",
        "Pathogen": "Foreign material (insect)",
        "Notes": "[original product: 春ウコン+紫ウコン粉末 100g] "
                 "[original company: 比嘉製茶]",
    }
    anchors = anchors_for(row)
    assert "比嘉製茶" in anchors, anchors
    assert any("ウコン" in a for a in anchors), anchors


def _anchors_latin_only(row, limit: int = 10):
    """anchors_for as it read names BEFORE this morning: Latin letters only,
    then the Pathogen fallback."""
    out = []
    for field in ("Company", "Brand", "Product"):
        for tok in re.findall(r"[A-Za-zÀ-ÿ]{5,}", str(row.get(field, "") or "")):
            t = _norm(tok)
            if t:
                out.append(t)
    if not out:
        for tok in re.findall(r"[A-Za-z]{5,}", str(row.get("Pathogen", "") or "")):
            t = _norm(tok)
            if t:
                out.append(t)
    return list(dict.fromkeys(out))[:limit]


def test_every_name_anchor_the_old_check_had_is_still_there():
    """check() passes on ANY hit, so adding anchor sources is one-directional
    — but only if nothing was taken away. Measured over every published row:
    wherever the Latin-only reader found a name anchor, that anchor is still
    among the new ones, so no row whose page corroborated an anchor before
    can start failing now.

    The rows the old reader could NOT name are the point of the change: for
    those it returned the English Pathogen word, which is what rejected two
    genuine CAA recalls. Those are asserted separately above.
    """
    lost = []
    for r in _rows():
        old = [a for a in _anchors_latin_only(r) if a not in ("pesticide",)]
        if not old:
            continue
        new = set(anchors_for(r))
        # The limit truncates at 10, so compare the anchors that survive it.
        missing = [a for a in old[:10] if a not in new and a not in _GENERIC_OK]
        if missing:
            lost.append((r.get("Source"), str(r.get("Product"))[:40], missing))
    assert not lost, lost[:6]


#: _GENERIC filtering already dropped these before today; they are not losses.
from pipeline._provenance import _GENERIC as _GENERIC_OK            # noqa: E402


# ── 2. the detector knows a tray from a translation ───────────────────────

@pytest.mark.parametrize("text", [
    "roulade pistache fe barquette sous atmosphère protectrice",
    "buchette cendree 150gr",
    "ravioles au chevre barquette 240 gr",
])
def test_the_three_french_products_of_this_morning_need_english(text):
    assert product_needs_english(text)


@pytest.mark.parametrize("text", [
    # The French name KEPT inside brackets beside an English description —
    # the false-positive mode _language's header warns about. Both of these
    # are published rows and both must stay passing.
    "Vanilla praline rolled yule log / mini log "
    "(bûche / bûchette roulée pralinée vanille)",
    "Reblochon de Savoie AOP farmhouse cheese 450 g",
    "Ash-coated cheese log (bûchette cendrée), 150 g, sold at the service counter",
    "Pistachio meat roulade, tray packed under protective atmosphere",
])
def test_an_english_description_that_keeps_the_french_name_still_passes(text):
    assert not product_needs_english(text)


def test_roulade_and_sous_are_left_out_on_purpose():
    """"roulade" is an English culinary word and "sous" is English in "sous
    vide". Adding either would flag English descriptions, so the fix adds
    only vocabulary English never uses."""
    assert not product_needs_english("Beef roulade with herb stuffing")
    assert not product_needs_english("Salmon fillet, sous vide, 180 g")


# ── 3. the register this pass leaves behind ───────────────────────────────

def test_no_published_product_carries_the_new_vocabulary_untranslated():
    offenders = [(r.get("Source"), str(r.get("Product"))[:70])
                 for r in _rows() if product_needs_english(r.get("Product"))]
    assert not offenders, offenders[:8]


def test_no_live_row_cites_the_ages_contacts_page():
    """Weekly_Review carried an AGES (AT) row whose URL was the agency's
    contacts/FAQ page, for a recall that is already published as a BVL (DE)
    row on the German notice itself (lebensmittelwarnung.de 261121_22_BW,
    Parmentine Speisekartoffeln rot, glycoalkaloids). The duplicate was
    removed; its archive copy in Rejected stays, annotated."""
    bad = [r for r in _rows()
           if "kontakte-faq" in str(r.get("URL") or "").lower()]
    assert not bad, bad[:4]
