# -*- coding: utf-8 -*-
"""A regulator's HELP page and its TOPIC index are not recalls.

WHY THIS TEST EXISTS (morning fix 2026-12-03)
─────────────────────────────────────────────
Two shapes in the "regulator page that is not a notice" family had no
filter, and each failed in its own way.

1. THE HELP / CONTACT / FAQ PAGE reached the PUBLIC REGISTER. Recalls[119]
   was published on 2026-11-21 as

       Source   AGES (AT)   Country Austria   Tier 2
       Company  Parmentine  Product "Fried potatoes"
       Pathogen Glycoalkaloids exceeding limit
       URL      https://www.ages.at/mensch/produktwarnungen-
                produktrueckrufe/kontakte-faq

   That URL is AGES's "Produktwarnungen & Produktrückrufe — Kontakte & FAQ"
   page. It is the same page for every Austrian warning, so it identifies
   no recall, and it acted as a magnet: the identical URL also sits on
   Weekly_Rejected[494], a Wittenseer Quelle soft-drink row with nothing to
   do with potatoes, and on six further archive rows whose Product is the
   page's own title, "Produktwarnungen Kontakte & FAQ". Seven rejections of
   one URL, and one publication of it.

   verify_urls did not catch it either: its host check passed (ages.at does
   belong to AGES) and its landing-page check reads
   KNOWN_REGULATOR_LANDINGS, which held the old /konsument/ path and not
   the /mensch/ one AGES now serves.

2. THE TOPIC INDEX was re-queued nightly. The DDGS gap finder put
   salute.gov.it/new/it/tema/valutazione-e-comunicazione-del-rischio-
   alimentare/ — the Italian ministry's standing page on food-risk
   assessment, "tema" being Italian for topic — into Pending with the page
   heading cut mid-title as the Product ("Valutazione e comunicazione del
   ...") and Regulation (EU) 2024/2895 as the Reason. The 2026-12-01
   morning fix rejected it with that reason written in; the gap finder
   queued THE SAME URL again at 2026-12-02T00:11:41Z, and the re-queued row
   held tests/test_an_agency_headline_is_not_a_firm_and_a_food.py red on
   main. The 2026-11-23 pass had added sezione / sección / secção /
   rubrique / kategorie / categoria / category for exactly this shape and
   had not added tema.

WHAT THIS TEST HOLDS
    · Both shapes are generic in all FOUR independent copies of the
      generic-URL vocabulary that this tree carries. _url_filters.py says
      in its own docstring that it is the single source of truth and that
      "Drift impossible", but merge_master, _gap_finder_guards and
      review/url_validator each still keep a private list. Until that is
      refactored, the four are at least held in step for these shapes.
    · Real per-recall URLs stay publishable — the regression that a wide
      "contact|about" pattern would cause.
    · No live row in the register cites a page of either shape.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"

# The pages that must never be read as a recall.
NOT_A_RECALL = (
    # 1. the help / contact / FAQ shape
    "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe/kontakte-faq",
    "https://www.livsmedelsverket.se/om-oss/kontakt/",
    "https://www.cdc.gov/campylobacter/about/index.html",
    "https://www.cdc.gov/cryptosporidium/about/index.html",
    # 2. the topic-index shape
    "https://www.salute.gov.it/new/it/tema/valutazione-e-comunicazione-del-rischio-alimentare/",
    "https://www.salute.gov.it/new/it/tema/sistema-di-controllo-della-sicurezza-alimentare",
)

# The AGES listing ROOT, in both languages. This one is fixed by an entry in
# KNOWN_REGULATOR_LANDINGS rather than by a pattern, so only the canonical
# module knows it: the whitelisted-landing set is _url_filters' own concept
# and the three private copies carry no equivalent. AGES moved this section
# to /mensch/ and the set still held only the old /konsument/ path.
LISTING_ROOTS = (
    "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe",
    "https://www.ages.at/en/human/product-warnings-product-recalls",
)

# Real per-recall notices. A filter that refuses any of these is too wide:
# every one of them is cited by a published row of this register.
REAL_RECALLS = (
    "https://rappel.conso.gouv.fr/fiche-rappel/24247/interne",
    "https://rappel.conso.gouv.fr/fiche-rappel/24196/interne",
    "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe/produkt/"
    "finis-feinstes-bio-weizenkeime-150g",
    "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe/produkt/"
    "milbona-high-protein-pudding-schoko-200g",
    "https://www.ages.at/en/human/product-warnings-product-recalls_produkt/"
    "tafeltrauben-kernlos-hell-500g-von-villafrut-srl",
    "https://www.lebensmittelwarnung.de/___lebensmittelwarnung.de/Meldungen/2026/"
    "11_November/261121_22_BW_Kartoffeln/261121_22_BW_Kartoffeln.html",
    "https://www.salute.gov.it/new/sites/default/files/external_data/"
    "avvisi_sicurezza_alimentare/MODULODIRICHIAMOSALAME_1795775594.pdf",
    "https://www.fsis.usda.gov/recalls-alerts/"
    "fsis-issues-public-health-alert-meat-and-poultry-products-containing-biscuits",
    "https://recalls-rappels.canada.ca/en/alert-recall/"
    "yotvata-brand-caciotta-peperoncino-cheese-recalled-due-staphylococcus-aureus",
    "https://www.aesan.gob.es/alertas/2026_86",
    "https://www.mattilsynet.no/tilbakekallinger/"
    "sunkost-superfood-kakaopulver-tilbakekalles",
    "https://www.gov.pl/web/gis/ostrzezenie-publiczne-dotyczace-zywnosci-"
    "stwierdzenie-przekroczenia-najwyzszego-dopuszczalnego-poziomu-"
    "ochratoksyny-a-w-mielonej-kawie",
)


# ── the four independent implementations ──────────────────────────────────
def _canon_filters():
    from pipeline._url_filters import is_generic_url
    return is_generic_url


def _merge_master():
    from pipeline.merge_master import _GENERIC_URL_PATTERNS as pats

    def f(url: str) -> bool:
        return any(re.search(p, url, re.I) for p in pats)
    return f


def _gap_guards():
    from pipeline._gap_finder_guards import is_generic_url
    return is_generic_url


def _url_validator():
    from review.url_validator import is_generic_url
    return is_generic_url


IMPLS = {
    "pipeline/_url_filters.py": _canon_filters,
    "pipeline/merge_master.py:_GENERIC_URL_PATTERNS": _merge_master,
    "pipeline/_gap_finder_guards.py": _gap_guards,
    "review/url_validator.py": _url_validator,
}


@pytest.mark.parametrize("impl_name", sorted(IMPLS))
@pytest.mark.parametrize("url", NOT_A_RECALL)
def test_every_copy_of_the_vocabulary_refuses_a_help_or_topic_page(impl_name, url):
    """All four lists, not just the canonical one. The three private copies
    are what the gap finders and the promotion gate actually consult."""
    is_generic = IMPLS[impl_name]()
    assert is_generic(url), (
        f"{impl_name} does not refuse {url}\n"
        "This is a regulator help/contact/FAQ page or a topic index, not a "
        "per-recall notice. The AGES FAQ page reached the public register "
        "through exactly this hole on 2026-11-21."
    )


@pytest.mark.parametrize("url", REAL_RECALLS)
def test_the_new_patterns_do_not_refuse_a_real_recall(url):
    """The regression a wide contact|about|help pattern would cause: the
    segment must BE the help word and must be last (or last before a bare
    index.html), so a recall slug that merely contains one of those words
    still publishes."""
    is_generic = _canon_filters()
    assert not is_generic(url), (
        f"a real per-recall notice is being refused as generic: {url}"
    )


@pytest.mark.parametrize("url", LISTING_ROOTS)
def test_the_canonical_list_refuses_the_ages_listing_root(url):
    """KNOWN_REGULATOR_LANDINGS held ages.at/konsument/lebensmittelwarnungen
    and not the /mensch/ path AGES serves now, which is also why
    pipeline/verify_urls.py — whose landing check reads that set — reported
    no structural problem for Recalls[119]."""
    assert _canon_filters()(url), (
        f"the AGES product-warning listing root is not whitelisted: {url}"
    )


def test_the_canonical_list_and_merge_masters_mirror_agree_on_both_shapes():
    """_url_filters.py's docstring claims every caller imports from it and
    that drift is impossible. Three callers keep their own list instead, so
    the claim is checked here for the shapes this pass added."""
    a, b = _canon_filters(), _merge_master()
    disagree = [u for u in NOT_A_RECALL + REAL_RECALLS if a(u) != b(u)]
    assert disagree == [], (
        "pipeline/_url_filters.py and merge_master._GENERIC_URL_PATTERNS "
        f"disagree on: {disagree}"
    )


def _rows(sheet):
    import openpyxl
    if not XLSX.exists():                                   # pragma: no cover
        pytest.skip("no workbook")
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    if sheet not in wb.sheetnames:
        wb.close()
        return []
    vals = list(wb[sheet].values)
    wb.close()
    if not vals:
        return []
    hdr = [str(h) for h in vals[0]]
    return [dict(zip(hdr, r)) for r in vals[1:] if any(r)]


_TOPIC_OR_HELP = re.compile(
    r"/(?:tema|temi|thema|themen|theme|themes|topic|topics|argomento|argomenti)"
    r"/[^/?#]+/?$"
    r"|/(?:kontakte[-_]?faq|faqs?|kontakte?|contacts?|contatti|contacto|"
    r"about|about[-_]us|ueber[-_]uns|hilfe|help)(?:[-_][^/?#]*)?"
    r"(?:/index\.html?)?/?$",
    re.I,
)


@pytest.mark.parametrize("sheet", ["Recalls", "Pending", "Weekly_Review"])
def test_no_live_row_cites_a_help_page_or_a_topic_index(sheet):
    """The data side. Recalls[119] (AGES FAQ page) is removed and Pending[6]
    (the Italian topic page) is rejected by tools/repair_2026_12_03.py; the
    archive copies stay, because archives are append-only."""
    bad = [(str(r.get("Date"))[:10], str(r.get("Source")),
            str(r.get("Product"))[:50], str(r.get("URL")))
           for r in _rows(sheet)
           if _TOPIC_OR_HELP.search(str(r.get("URL") or ""))]
    assert bad == [], (
        f"{len(bad)} live row(s) in {sheet} cite a regulator help page or "
        f"topic index instead of a per-recall notice:\n  "
        + "\n  ".join(map(str, bad))
    )
