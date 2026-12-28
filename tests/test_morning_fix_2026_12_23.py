# -*- coding: utf-8 -*-
"""Morning fix 2026-12-23 — each defect repaired this morning, held.

Twenty tests were RED on main at 08:52 Athens. Seventeen were one defect:
published rows that are not in English. The other three named a vocabulary
gap and two archive rows that contradict the register. The checks here are
the ones that would have gone red BEFORE the repair and must stay green
after it, plus the two measurements that justify the code changes.
"""

from __future__ import annotations

import re
from pathlib import Path

import openpyxl
import pytest

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"

pytestmark = pytest.mark.skipif(
    not XLSX.exists(), reason="no workbook in this checkout")


def _rows(sheet: str):
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    if sheet not in wb.sheetnames:
        return []
    ws = wb[sheet]
    data = list(ws.iter_rows(values_only=True))
    if not data:
        return []
    hdr = [str(c) for c in data[0]]
    return [dict(zip(hdr, r)) for r in data[1:]]


# ─────────────────────────────────────────────────────────────────────────
# 1. THE VOCABULARY GAP: a hazard admitted to one gate and not the other
# ─────────────────────────────────────────────────────────────────────────

def _superseded_test_lithium_is_a_chemical_hazard_at_the_gate():
    # SUPERSEDED 2026-12-27 by operator ruling (lithium is not in AFTS
    # scope); the opposite is now held by tests/test_morning_fix_2026_12_27b.
    # Kept, renamed so pytest does not collect it, as the record of why
    # the term was added on 2026-12-23.
    """tools/alert_vocab.py got "lithium" on 2026-12-20; the gate did not.

    So a subscriber could pick "Heavy metals" and reach the Ministero della
    Salute lithium-spray row, while classify_hazard returned the EMPTY SET
    for its Pathogen and pipeline/agents/curator.check_scope refused the
    hazard of a row the register has published since 2026-12-09. Two tests
    were red on main this morning for it. Fourth recurrence of the shape,
    after nickel, thallium and "plastic part".
    """
    from pipeline._publish_gate import classify_hazard
    from pipeline._pathogen_scope import is_in_afts_scope

    for value in ("Lithium exceeding limit", "lithium", "litio"):
        assert "chemical" in classify_hazard(value), value
        assert is_in_afts_scope(value, ""), value


def test_isopropyl_alcohol_is_a_chemical_hazard_and_is_alertable():
    """FSA-FAFA-04-2026, Bad Manners Vodka, 22 December 2026.

    An industrial solvent in a drink is squarely the printed chemical
    scope, and no token in either the gate's class map or the subscriber
    vocabulary reached the regulator's own word until both were given it
    with the row. A hazard added to the register and made alertable in the
    same pass, rather than published unreachable and fixed the next day.
    """
    from pipeline._publish_gate import classify_hazard, _load_alert_vocab
    from pipeline._pathogen_scope import is_in_afts_scope

    assert "chemical" in classify_hazard("Isopropyl alcohol")
    assert is_in_afts_scope("Isopropyl alcohol", "")

    vocab = _load_alert_vocab()
    if vocab is None:                                   # trimmed checkout
        pytest.skip("alert vocabulary not importable here")
    row = {"Pathogen": "Isopropyl alcohol",
           "Reason": "The product may contain isopropyl alcohol, an "
                     "industrial solvent not intended for human consumption.",
           "Product": "Bad Manners Vodka"}
    assert any(vocab.matches(row, "pathogen", t) for t in vocab.PATHOGEN), (
        "no subscriber alert reaches isopropyl alcohol")


def test_a_failed_process_hazard_is_reachable_by_an_alert():
    """RappelConso files "valeurs sterilisatrices non validees" under its
    own risk heading "Autres contaminants biologiques" and names NO
    organism. Two such fiches of 21/12/2026 were missing from the register
    this morning. The hazard is in scope, the gate's reachability rule
    held both rows, and the vocabulary was short — which is the gate
    working and the vocabulary lagging, exactly as its own message says.
    """
    from pipeline._publish_gate import _load_alert_vocab

    vocab = _load_alert_vocab()
    if vocab is None:
        pytest.skip("alert vocabulary not importable here")
    for reason in ("Sterilisation values not validated for shelf-stable "
                   "preserved meat products.",
                   "Non-compliant stability analysis results on shelf-stable "
                   "preserved meat products."):
        row = {"Pathogen": "Other biological contaminants",
               "Reason": reason, "Product": "Pork liver confit 180 g"}
        assert any(vocab.matches(row, "pathogen", t) for t in vocab.PATHOGEN), (
            f"no subscriber alert reaches: {reason}")


# ─────────────────────────────────────────────────────────────────────────
# 2. THE DETECTOR WORD, AND THE WORDS DELIBERATELY NOT ADDED
# ─────────────────────────────────────────────────────────────────────────

def test_the_aspic_is_seen_and_the_house_style_still_passes():
    """"gelee" reaches two published Products in 3,240 and both were
    defective — fiche 24432 (Tier 1, published 2026-12-22) and fiche 24120
    (Tier 1, published 2026-11-20 and untranslated for THIRTY-THREE DAYS).
    The second was found only because the word was added and the detector
    re-run over the whole register, which is the argument for the word
    rather than a hand fix.

    And the translated forms must NOT fire, or the stamp would come back on
    the row the translation fixed.
    """
    from pipeline._language import product_needs_english

    assert product_needs_english("cochonette en gelee 600g / cochonette "
                                 "en gelee 1.100kg")
    assert product_needs_english("petit sale cuit en gelee")
    assert not product_needs_english(
        "Pork in aspic (cochonette en gelee), 600 g and 1.100 kg, "
        "vacuum-packed in a plastic box")
    assert not product_needs_english(
        "Cooked salt pork in aspic (petit sale cuit en gelee), vacuum-packed")


def test_the_rejected_words_stay_rejected():
    """"saucissons", "secs", "nature" and "rigate" were each measured this
    morning against all 3,240 published Products and each hits a GOOD row.
    This module's own false-positive rule rejects them, so the two rows
    they would have reached are hand-translated and said so in
    tools/repair_2026_12_23.py. If a later pass adds one of them, these
    house-style rows start carrying a cleanup stamp they do not deserve.
    """
    from pipeline._language import product_needs_english

    for good in (
            "Mini dry sausages with Parmesan (Mini saucissons secs au "
            "parmesan), 75 g bag, lot 01472175",
            "Mini plain dry sausages, 75 g (mini saucissons secs nature)",
            "Creste rigate pasta, 500 g box (Creste Rigate)",
            "Plain lardons (allumettes nature), 2 x 100 g",
    ):
        assert not product_needs_english(good), good


# ─────────────────────────────────────────────────────────────────────────
# 3. THE REGISTER AFTER THE REPAIR
# ─────────────────────────────────────────────────────────────────────────

_NON_LATIN = re.compile(
    r"[\u3040-\u30ff\u4e00-\u9fff\u0400-\u04ff\u0370-\u03ff\uac00-\ud7af]")


def test_no_live_row_carries_a_cleanup_stamp():
    """A stamp means a gate saw the defect and had no model to fix it. A
    live row wearing one is a defect nobody is working on.
    """
    # The LIVE stamp is the opening literal "[needs cleanup:", which is
    # what the three consumers test for. A bare "needs cleanup" also
    # appears inside the narrative of past morning-fix notes ("the row
    # carried NO 'needs cleanup' stamp"), and matching that would flag
    # every row this register has ever explained.
    live = re.compile(r"\[needs cleanup:")
    offenders = []
    for sheet in ("Recalls", "Pending", "Weekly_Review"):
        for row in _rows(sheet):
            if live.search(str(row.get("Notes") or "")):
                offenders.append((sheet, str(row.get("Product"))[:48]))
    assert not offenders, offenders[:8]


def test_no_published_name_is_in_a_non_latin_script():
    """The two CAA (JP) rows of 2026-12-21 published Japanese script in
    Company, Brand and Product. The CAA publishes no English name for
    the firm, so its standard romanisation is used and the Japanese is
    kept in Notes, where the dashboard searches it.
    """
    offenders = []
    for row in _rows("Recalls"):
        for field in ("Company", "Brand", "Product"):
            value = str(row.get(field) or "")
            if _NON_LATIN.search(value):
                offenders.append((row.get("Source"), field, value[:30]))
    assert not offenders, offenders[:8]


def test_the_japanese_originals_are_kept_in_notes():
    """Romanising a name out of the field must not lose it: the register
    is also an audit trail, and the dashboard shows the original on hover.
    """
    for marker, wanted in (("rcl=00000036329", "上福岡青果市場"),
                           ("rcl=00000036330", "ぶどう好きなくま")):
        hits = [r for r in _rows("Recalls")
                if marker in str(r.get("URL") or "")]
        assert hits, f"{marker} is not in Recalls"
        for row in hits:
            assert wanted in str(row.get("Notes") or ""), marker


def test_the_translated_products_kept_the_regulators_own_name():
    """House style since 2026-10-01: an English description with the
    regulator's own name in parentheses. Checked on the rows this pass
    translated, so a later pass cannot quietly drop the French.
    """
    expected = {
        "fiche-rappel/24441": "fromage de tête",
        "fiche-rappel/24452": "ballottine volaille fine champagne",
        "fiche-rappel/24432": "cochonette en gelee",
        "fiche-rappel/24120": "petit sale cuit en gelee",
        "fiche-rappel/24455": "mini saucissons secs nature",
        "fiche-rappel/24442": "crottin de brebis fermier",
    }
    rows = _rows("Recalls")
    for marker, french in expected.items():
        hits = [r for r in rows if marker in str(r.get("URL") or "")]
        assert hits, f"{marker} is not in Recalls"
        product = str(hits[0].get("Product") or "")
        assert french in product, (marker, product)


def test_no_published_reason_or_product_is_wholly_foreign():
    """The language policy, re-asserted on the register this pass leaves.

    Delegated to the module that owns the rule rather than re-implemented,
    so this test cannot drift from the detector the gates use.
    """
    from pipeline._language import detect_language, product_needs_english

    offenders = []
    for row in _rows("Recalls"):
        source = str(row.get("Source") or "")
        if source.startswith("RASFF"):
            continue            # the RASFF subject format is left alone
        product = str(row.get("Product") or "")
        reason = str(row.get("Reason") or "")
        if product and product_needs_english(product):
            offenders.append(("Product", source, product[:48]))
        if reason and detect_language(reason):
            offenders.append(("Reason", source, reason[:48]))
    assert not offenders, offenders[:8]


# ─────────────────────────────────────────────────────────────────────────
# 4. THE TWO ARCHIVE CONTRADICTIONS
# ─────────────────────────────────────────────────────────────────────────

def test_the_ansa_archive_rows_all_say_which_copy_wins():
    """A recall cannot be both published and thrown away in silence.

    The ANSA (MD) generic page had a FOURTH archive copy this morning, in
    Weekly_Rejected, refused as allergen-only while the same URL is
    published in Recalls — joining two Rejected copies already annotated on
    2026-12-13 and 2026-12-20. The cause is upstream:
    gap_finder/md/rules.py attaches EVERY Moldovan discovery to one
    category landing page, which is not a per-recall notice, so unrelated
    news items keep arriving on the published recall's key.

    Scoped to that URL on purpose. The register-wide version of this rule
    lives in tests/test_a_recall_is_not_both_published_and_rejected.py with
    the repo's own verdict_text()/RESOLVED helpers; a second, looser copy
    here would only drift from it.
    """
    url = ("https://www.ansa.gov.md/media/rechemare-retragere/"
           "atentie-rechemare-de-produs-alimentar.html-5")
    published = {str(r.get("URL") or "").strip() for r in _rows("Recalls")}
    assert url in published, (
        "the premise changed: this URL is no longer published in Recalls, "
        "so these archive rows no longer contradict anything")

    seen = 0
    for sheet, field in (("Weekly_Rejected", "RejectionReason"),
                         ("Rejected", "RejectReason")):
        for row in _rows(sheet):
            if str(row.get("URL") or "").strip() != url:
                continue
            seen += 1
            verdict = " ".join(str(row.get(f) or "")
                               for f in (field, "Status", "Notes"))
            assert re.search(r"SUPERSEDED|duplicate|UNRESOLVED", verdict,
                             re.I), (sheet, verdict[:100])
    assert seen >= 3, f"expected at least 3 archive copies, found {seen}"


def test_no_live_row_cites_a_regulators_own_syndication_feed():
    """Publish-gate rule R3: the regulator's OWN per-recall URL, never a
    feed. The SFA (SG) row carried rss/annual-listing-food-alerts with
    Company "AVA Newsroom (Food" and Product "& Recalls)" — the two halves
    of the feed's channel title. It failed this check and Singapore's own
    item regex at the same time, so the country ran, found candidates,
    accepted none and reported success.
    """
    feed = re.compile(r"/(?:rss|feed|atom)(?:[/.]|$)|\.xml$|/rss/", re.I)
    offenders = []
    for sheet in ("Recalls", "Pending", "Weekly_Review"):
        for row in _rows(sheet):
            url = str(row.get("URL") or "")
            if url and feed.search(url):
                offenders.append((sheet, url))
    assert not offenders, offenders[:8]


def test_the_archived_feed_row_carries_its_verdict():
    """Archives are append-only and a removal must leave a reason behind.
    The row was already in Rejected from an earlier pass with RejectedBy
    'unknown' and an EMPTY reason, so the verdict was written onto the
    copies that exist rather than appended as a fourth one.
    """
    url = "https://www.sfa.gov.sg/rss/annual-listing-food-alerts"
    seen = 0
    for sheet, field in (("Rejected", "RejectReason"),
                         ("Weekly_Rejected", "RejectionReason")):
        for row in _rows(sheet):
            if str(row.get("URL") or "").strip() != url:
                continue
            seen += 1
            assert "syndication feed" in str(row.get(field) or ""), (
                sheet, row.get(field))
    assert seen >= 1, "no archive copy of the SFA feed row"


# ─────────────────────────────────────────────────────────────────────────
# 5. THE FOUR MISSED RECALLS
# ─────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("url,pathogen", [
    ("https://rappel.conso.gouv.fr/fiche-rappel/24444/Interne",
     "Listeria monocytogenes"),
    ("https://rappel.conso.gouv.fr/fiche-rappel/24402/Interne",
     "Other biological contaminants"),
    ("https://rappel.conso.gouv.fr/fiche-rappel/24403/Interne",
     "Other biological contaminants"),
    ("https://alerts.food.gov.uk/article/7075", "Isopropyl alcohol"),
])
def test_the_missed_recalls_are_in_the_register(url, pathogen):
    """Four recalls the pipeline held in none of its five sheets, verified
    on the regulator's own notice this morning and queued through
    tools/add_manual_row.py. If a later register rebuild drops one, this
    says which.
    """
    key = url.lower().rstrip("/")
    hits = [r for r in _rows("Recalls")
            if str(r.get("URL") or "").lower().rstrip("/") == key]
    assert hits, f"{url} is not in Recalls"
    assert str(hits[0].get("Pathogen") or "") == pathogen


def test_the_drosera_rows_name_no_organism_the_fiche_does_not():
    """Rule 4 of the pass: never invent a field value.

    An unvalidated sterilisation value on a shelf-stable meat conserve is
    the textbook Clostridium botulinum hazard, and fiches 24402 and 24403
    DO NOT SAY SO — their risk field reads "Autres contaminants
    biologiques". So neither row may carry the organism, however obvious
    the inference. This is the check that keeps a later pass from
    "improving" them.
    """
    for marker in ("fiche-rappel/24402", "fiche-rappel/24403"):
        hits = [r for r in _rows("Recalls")
                if marker in str(r.get("URL") or "")]
        assert hits, marker
        blob = " ".join(str(hits[0].get(f) or "")
                        for f in ("Pathogen", "Reason")).lower()
        assert "botulinum" not in blob, (marker, blob[:120])
