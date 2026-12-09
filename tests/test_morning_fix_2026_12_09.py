# -*- coding: utf-8 -*-
"""An authority's OWN per-recall URL must pass that authority's own gate.

INCIDENT 2026-12-09, found by the morning fix pass.

tests/test_a_recall_is_not_both_published_and_rejected.py went red on main
with one row. Weekly_Rejected, written at 06:20 that morning by
gap_finder/fi/rules.py:

    Date              2026-11-25
    Source            Ruokavirasto (FI)
    Product           K-Supermarket Tapiolan kalapihveissä nitriittisuolaa
    URL               https://www.ruokavirasto.fi/elintarvikkeet/
                        ohjeita-kuluttajille/takaisinvedot-2023-/
                        k-supermarket-tapiolan-kalapihveissa-nitriittisuolaa/
    RejectionReason   no-authority-url: no official Ruokavirasto
                      press-release URL in the source article
                      (news-only discovery)

The verdict says the authority URL could not be found. The authority URL is
in the row's own URL column, and the same recall has been PUBLISHED in
Recalls since 2026-11-26.

WHY. pipeline/gap_finder/countries/fi.py carried

    authority_item_url_regex = r"(takaisinveto|varoitus|tiedote|uutiset)"

and Ruokavirasto publishes every per-recall page under the PLURAL index
segment "takaisinvedot-2023-". Finnish inflects the stem — takaisinvedo-t
against takaisinvet-o — so "takaisinvedot" does not contain "takaisinveto",
url_is_authority_item() returned "" for the authority's own recall page, and
pipeline/gap_finder/extractor.py took the force-reject branch.

WHAT IT COST. The same gate had already thrown away a recall outright:
Ruokavirasto 03.12.2026, "Hyväksymätöntä uuselintarviketta ravintolisissä"
— THERA Nordic Oy, all batches of Rezcue and Healia, zinc carnosine as an
unapproved novel food — rejected on 05.12 with its own authority URL on it
and present in NO sheet of the register until the morning pass restored it.
Only two of the four Ruokavirasto rows in Recalls are reachable by the old
regex, and both only because their slug happens to repeat the singular word.

THE SHAPE, SWEPT. The same question was put to every country config at
once: does this authority's own item regex accept the URLs of the rows this
register has ALREADY PUBLISHED from that authority's own domain? Of 392 such
rows, 19 were refused, in four countries:

    es  11  https://www.aesan.gob.es/alertas/2026_88  and /en/alertas/...
            the regex knew only the legacy AECOSAN path
    fi   2  the plural index segment above
    at   1  https://www.ages.at/en/human/
            product-warnings-product-recalls_produkt/<slug>
            — the English path, where the regex held three German words
    (plus the 5 pre-existing INDEX_OR_NEWS rows below)

That is this file's test: a published row's own authority URL is the best
evidence there is of what a per-recall page looks like on that host, and a
gate that refuses it refuses real recalls. It runs for every country, so the
next config written against one spelling of a regulator's URL scheme fails
here rather than in six weeks of silent no-authority-url rejections.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"


#: Published rows whose URL is NOT a per-recall page at all — a section index
#: or a news article on the authority's domain. Refusing them is correct, and
#: they are a different (older) defect: the row should carry the per-recall
#: URL. Frozen literally so a new one fails this test instead of joining a
#: pile, and so that closing one is visible as a deletion from this list.
INDEX_OR_NEWS = {
    # the EFET press-release LISTING, not one press release
    "https://www.efet.gr/index.php/el/enimerosi/deltia-typou",
    # the Ministero della Salute recall LISTING
    "https://www.salute.gov.it/new/it/avvisi/avvisi-e-richiami-di-prodotti-alimentari",
    # a Ministero della Salute news item (p3_2_1_1_1.jsp), not a
    # dettaglioRichiamo form — see the 2026-09-26 note in countries/it.py
    "https://www.salute.gov.it/portale/news/p3_2_1_1_1.jsp"
    "?lingua=italiano&menu=richiami&p=daevidenza&id=6843",
    # an AGES news item about a Europe-wide Salmonella outbreak
    "https://www.ages.at/en/news/detail/europaweiter-krankheitsausbruch-durch-salmonellen",
    # an AESAN "actualidad" news item about suspected salmonellosis cases
    "https://www.aesan.gob.es/actualidad/actualidad-noticias/"
    "Informaci-n-sobre-la-sospecha-de-casos-de-salmonelosis-asociados-a-huevos",
}


def _configs():
    from pipeline.gap_finder import countries
    return {c: countries.get(c) for c in countries.all_codes()}


def _published_rows():
    if not XLSX.exists():                                   # pragma: no cover
        pytest.skip("no workbook")
    import pandas as pd
    df = pd.read_excel(XLSX, "Recalls")
    return [{"URL": str(r.URL or ""), "Country": str(r.Country or ""),
             "Date": str(r.Date or "")[:10]}
            for r in df.itertuples()]


def test_every_published_authority_url_passes_its_own_item_regex():
    """The gate must accept the URLs this register already publishes."""
    from pipeline.gap_finder.authority_url_finder import (
        host_is_authority, url_is_authority_item)

    cfgs = _configs()
    by_name = {(c.name_en or "").lower(): c for c in cfgs.values()}

    refused, checked = [], 0
    for row in _published_rows():
        cfg = by_name.get(row["Country"].lower())
        url = row["URL"]
        if cfg is None or not url.startswith("http"):
            continue
        if not host_is_authority(url, cfg):
            continue
        if not (getattr(cfg, "authority_item_url_regex", "") or "").strip():
            continue
        checked += 1
        if url_is_authority_item(url, cfg):
            continue
        if url.split("#", 1)[0].rstrip("/") in {u.rstrip("/") for u in INDEX_OR_NEWS}:
            continue
        refused.append(f"{cfg.code} {row['Date']} {url}")

    assert checked >= 300, (
        f"only {checked} published rows sit on their own authority's domain "
        "with an item regex — the sweep has lost its subject matter")
    assert not refused, (
        "%d published row(s) carry their authority's OWN per-recall URL and "
        "that authority's authority_item_url_regex refuses it, so the gap "
        "finder archives the same recall as 'no-authority-url … (news-only "
        "discovery)':\n  %s\n\nFix the regex in "
        "pipeline/gap_finder/countries/<code>.py — not this list."
        % (len(refused), "\n  ".join(refused)))


@pytest.mark.parametrize("code,url", [
    # Ruokavirasto: the plural index segment, with a slug after it
    ("fi", "https://www.ruokavirasto.fi/elintarvikkeet/ohjeita-kuluttajille/"
           "takaisinvedot-2023-/hyvaksymatonta-uuselintarviketta-ravintolisissa/"),
    ("fi", "https://www.ruokavirasto.fi/elintarvikkeet/ohjeita-kuluttajille/"
           "takaisinvedot-2023-/k-supermarket-tapiolan-kalapihveissa-nitriittisuolaa/"),
    # and the singular spelling the old regex knew must keep working
    ("fi", "https://www.ruokavirasto.fi/elintarvikkeet/ohjeita-kuluttajille/"
           "takaisinvedot-2023-/kananmunien-takaisinveto2/"),
    # AESAN: the modern short path, in both languages
    ("es", "https://www.aesan.gob.es/alertas/2026_88"),
    ("es", "https://www.aesan.gob.es/en/alertas/2026_81"),
    ("es", "https://aesan.gob.es/alertas/2026_72"),
    # AGES: the English product-warning path
    ("at", "https://www.ages.at/en/human/product-warnings-product-recalls_produkt/"
           "tafeltrauben-kernlos-hell-500g-von-villafrut-srl"),
    # and the German one it already accepted
    ("at", "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe_produkt/"
           "irgendein-produkt"),
])
def test_a_per_recall_page_is_accepted(code, url):
    from pipeline.gap_finder import countries
    from pipeline.gap_finder.authority_url_finder import url_is_authority_item
    assert url_is_authority_item(url, countries.get(code)), (
        f"{code}: this is the authority's own per-recall page and the item "
        f"regex refuses it: {url}")


@pytest.mark.parametrize("code,url", [
    # A LISTING must never pass as a single recall. fi has no
    # authority_index_url, so the regex itself has to refuse its index:
    # the slug requirement is what does it.
    ("fi", "https://www.ruokavirasto.fi/elintarvikkeet/ohjeita-kuluttajille/"
           "takaisinvedot-2023-/"),
    ("fi", "https://www.ruokavirasto.fi/elintarvikkeet/ohjeita-kuluttajille/"
           "takaisinvedot-2023-"),
    # AESAN's legacy AECOSAN listing still matches the regex's legacy
    # alternative, so it is named as the index and url_is_index refuses it.
    ("es", "https://www.aesan.gob.es/AECOSAN/web/seguridad_alimentaria/"
           "alertas_alimentarias/"),
    # The AGES English LISTING has no "_produkt/" segment.
    ("at", "https://www.ages.at/en/human/product-warnings-product-recalls"),
    ("at", "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe"),
])
def test_an_index_is_still_refused(code, url):
    from pipeline.gap_finder import countries
    from pipeline.gap_finder.authority_url_finder import url_is_authority_item
    assert not url_is_authority_item(url, countries.get(code)), (
        f"{code}: this is the recall LISTING, not one recall, and the item "
        f"regex accepts it: {url}")


# ── the hazard the fi defect lost needs vocabulary at both gates ──────────
#
# An unapproved NOVEL FOOD is neither an additive nor a named organism, so
# it reached neither classify_hazard nor any subscriber alert word. Without
# both halves the restored THERA Nordic row would be refused at the Pending
# gate as "pathogen_out_of_scope" and, if it got past, would be invisible to
# every alert — which is the asymmetry _publish_gate's own docstring
# describes: a recall arriving with its hazard NAMED is refused, while the
# same recall with an empty Pathogen is enriched later and published.

NOVEL_FOOD_PATHOGEN = "Unapproved novel food (zinc carnosine)"


@pytest.mark.parametrize("text", [
    NOVEL_FOOD_PATHOGEN,
    "Hyväksymätöntä uuselintarviketta ravintolisissä",
    "The supplements contain zinc carnosine, an unapproved novel food whose "
    "safety as a food has not been assessed",
])
def test_an_unapproved_novel_food_is_in_scope(text):
    from pipeline._publish_gate import classify_hazard
    assert classify_hazard(text), (
        "an unapproved novel food is a chemical hazard in AFTS scope and "
        f"classify_hazard sees nothing in: {text!r}")


def test_a_novel_idea_is_not_a_novel_food():
    """The two-word needle must not fire on ordinary prose."""
    from pipeline._publish_gate import classify_hazard
    assert not classify_hazard("a novel approach to food safety training")


def test_the_novel_food_hazard_reaches_a_subscriber_alert():
    import tools.alert_vocab as V
    hits = [t for t in V.PATHOGEN
            if V.matches({"Pathogen": NOVEL_FOOD_PATHOGEN}, "pathogen", t)]
    assert hits, (
        f"no subscriber alert word reaches {NOVEL_FOOD_PATHOGEN!r} — add it "
        "to PATHOGEN in tools/alert_vocab.py and run "
        "python3 tools/gen_alert_vocab.py --write")


# ── the three Japanese count rows are NOT quietly published ───────────────

def test_a_bare_microbiological_count_stays_an_open_policy_question():
    """This pass did not legislate for the operator.

    Three CAA (JP) notices of 08-09/12/2026 state a bare count —
    "規格基準を上回る細菌数", "大腸菌群陽性", "一般生菌数約570000" — and
    "Coliform / total bacterial count" is in the KNOWN_OPEN ledger of
    tests/test_curator_scope_2026_09_09.py as a hygiene indicator rather than
    an organism. Adding vocabulary for it would have decided a policy
    question that is George's, so the rows were reported instead of queued.
    If he rules them in, the needle goes in the biological class and these
    three fiches are backfilled; this test is what says the ruling has not
    happened yet.
    """
    from pipeline._publish_gate import classify_hazard
    assert not classify_hazard("Coliform / total bacterial count"), (
        "the bare-count policy question now has vocabulary — if that is the "
        "operator's ruling, backfill CAA rcl=00000036256, 00000036258 and "
        "00000036260 and delete this test")


# ── an undeclared coloring agent is not an allergen ──────────────────────
#
# CAA (JP) rcl=00000036262, DOCE MANIA "清涼飲料 XAROPE DE GROSELHA",
# 掲載日 09/12/2026. Its 回収理由 names three findings: no license for
# soft-drink manufacture, "表示にない着色料の検出" (a coloring agent not on
# the label), and a missing country-of-origin statement. The publish gate
# refused the row —
#
#     Pathogen 'Uninspected product (hazard not assessed)' contradicts
#     Reason (['uninspected'] vs ['allergen'])
#
# — because the only class that saw the colorant sentence was "allergen",
# through the generic needle "not declared on the label". Allergen-only is
# out of AFTS scope, so a hazard the register has published since
# 2026-11-12 ("non-permitted colour", CFIA) was classified into the one
# category that removes the row.

def test_an_undeclared_coloring_agent_is_a_chemical_hazard():
    from pipeline._publish_gate import classify_hazard
    got = classify_hazard("a coloring agent not declared on the label "
                          "was detected")
    assert "chemical" in got, (
        "an undeclared coloring agent is an unapproved additive and in AFTS "
        f"scope; classify_hazard says {sorted(got)}")


def test_the_colorant_needle_reads_the_caas_own_word():
    """The CAA prints 表示にない着色料; the needle is that compound, not a bare word.

    tests/test_an_additive_over_a_limit_is_in_scope.py forbids a bare
    "colorant", "colour", "color" or "dye" in the chemical class, and it
    caught exactly that in the first cut of this fix. Only the two-word
    English forms and this Japanese compound are needles, so a French,
    German or Spanish notice naming a colorant is still unreached —
    deliberately, until one arrives and its own printed wording can be
    added from the page rather than guessed.
    """
    from pipeline._publish_gate import classify_hazard
    assert "chemical" in classify_hazard("表示にない着色料の検出")


def test_a_bare_colour_word_is_still_not_a_needle():
    """The guard that caught the first cut of this fix, restated here."""
    from pipeline._publish_gate import HAZARD_CLASS_KEYWORDS
    chem = {k.strip().lower() for k in HAZARD_CLASS_KEYWORDS["chemical"]}
    for bare in ("colorant", "colourant", "colour", "color", "dye",
                 "farbstoff", "colorante", "coloring", "colouring"):
        assert bare not in chem, (
            f"{bare!r} is a bare word in the chemical keyword list — it "
            f"will classify ordinary ingredient and quality prose as a "
            f"chemical hazard")


@pytest.mark.parametrize("text", [
    "the product has an unusual color",
    "available in three colours",
    "Chocolate Wafer Stick, 150g",
])
def test_the_colorant_needle_does_not_fire_on_ordinary_prose(text):
    from pipeline._publish_gate import classify_hazard
    assert "chemical" not in classify_hazard(text), (
        f"ordinary product prose classified as a chemical hazard: {text!r}")


def test_a_compound_pathogen_is_still_collapsed():
    """The half of the syrup defect this pass did NOT fix.

    The register holds "Chlorpyrifos (pesticide residue) and unauthorized
    dye E 122", so a Pathogen naming two findings is a shape it already
    uses. normalize_pathogen nevertheless collapses
    "Uninspected product (hazard not assessed) and an undeclared coloring
    agent" back to the first half, so the chemical half cannot be carried
    on the row and the contradiction rule still refuses it against a
    Reason that mentions the label. That is why CAA rcl=00000036262 is
    reported rather than published on 2026-12-09. When this test fails,
    the canonicaliser has learned compounds — queue that fiche.
    """
    from scrapers._models import normalize_pathogen
    compound = ("Uninspected product (hazard not assessed) and an "
                "undeclared coloring agent")
    assert normalize_pathogen(compound) == "Uninspected product (hazard not assessed)"
