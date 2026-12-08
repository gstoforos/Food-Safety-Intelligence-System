# -*- coding: utf-8 -*-
"""An FDA IMPORT ALERT is not a recall notice, and the Dec 7 French batch.

WHY THIS TEST EXISTS (morning fix 2026-12-08)
─────────────────────────────────────────────
1. THE IMPORT-ALERT PAGE WAS QUEUED TWICE. A Pending row carried

       Source  FDA            Country  United States   Tier 1
       Company "Import"       Product  "16-138"
       Pathogen "Listeria monocytogenes"   Date (empty)
       URL     https://www.accessdata.fda.gov/cms_ia/importalert_1185.html

   The page was read on 2026-12-08. Its heading is "Import Alert 16-138",
   its type is DWPE (Detention Without Physical Examination), it was
   published 09/02/2026, it covers "Various seafood products" from a Red
   List of firms in Burma, Thailand and Vietnam, and it names NO Listeria
   anywhere: the hazard on the row was not on the page, and neither was a
   company, a product or a date. An import alert is a standing instruction
   to FDA field staff, revised in place — the listing shape this repo
   refuses everywhere else.

   The SAME URL already sat in Rejected, rejected once by reviewer 1 as
   "The URL is for a general import alert on seafood products". That
   wording matches no marker in merge_master._TERMINAL_REJECTION_MARKERS,
   so the archived verdict was retryable and a gap finder queued the
   identical URL again. The row then held two tests red on main
   (test_a_product_name_is_not_a_reference_code and
   test_product_is_not_only_identifiers, both on Product "16-138").

   Fixed by vocabulary rather than by re-litigating the verdict: the
   cms_ia path and the bare IRES search root are refused in ALL FOUR
   copies of the generic-URL vocabulary this tree carries, so no gap
   finder and no promotion gate can accept the shape again.

2. THE DECEMBER 7 FRENCH BATCH. The morning sweep of the newest
   rappel.conso fiche numbers found four food recalls of 07/12/2026 that
   were in none of the five sheets: 24289 (Listeria monocytogenes, le
   patissier normand), 24291 and 24292 (Le Fumoir de la Guib', "Absence
   validation de barème" on shelf-stable canned products) and 24302
   (muscimol gummies). Each was read on its own fiche and queued through
   tools/add_manual_row.py. This test holds that they are in the register.

3. THE ONE ROW PUBLISHED IN THE LAST 26 h WAS FRENCH. Fiche 24313 (Aussitôt
   Bon, Pavés de Saumon Herbes & Epices 220g) was promoted by the offline
   promoter with both cleanup stamps on it and held eight further tests
   red. Its translation is pinned here by shape, not by string: the row
   must carry no cleanup stamp and its Product must read as English.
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

try:
    import openpyxl
except ImportError:                                         # pragma: no cover
    openpyxl = None


#: Pages that identify no recall.
NOT_A_RECALL = (
    "https://www.accessdata.fda.gov/cms_ia/importalert_1185.html",
    "https://www.accessdata.fda.gov/cms_ia/importalert_9900.html",
    "https://www.accessdata.fda.gov/cms_ia/ialist.html",
    "https://www.accessdata.fda.gov/scripts/ires/",
)

#: Real per-recall notices, including the four queued today. A filter that
#: refuses any of these is too wide.
REAL_RECALLS = (
    "https://rappel.conso.gouv.fr/fiche-rappel/24289/Interne",
    "https://rappel.conso.gouv.fr/fiche-rappel/24291/Interne",
    "https://rappel.conso.gouv.fr/fiche-rappel/24292/Interne",
    "https://rappel.conso.gouv.fr/fiche-rappel/24302/Interne",
    "https://rappel.conso.gouv.fr/fiche-rappel/24313/interne",
    "https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/"
    "raw-shrooms-recalls-rest-blend-gummies-due-possible-health-risk",
    # An IRES deep link carries a query and identifies one enforcement
    # report: deliberately NOT refused.
    "https://www.accessdata.fda.gov/scripts/ires/index.cfm?Product=cheese",
)

#: The fiches queued by this pass.
QUEUED_FICHES = ("24289", "24291", "24292", "24302")

CLEANUP_STAMPS = ("[needs cleanup: Product not in English]",
                  "[needs cleanup: Reason not in English]")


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
def test_every_copy_refuses_an_fda_import_alert(impl_name, url):
    is_generic = IMPLS[impl_name]()
    assert is_generic(url), (
        f"{impl_name} does not refuse {url}\n"
        "An FDA import alert is a standing DWPE list, not a per-recall "
        "notice. importalert_1185.html was queued into Pending twice, the "
        "second time after reviewer 1 had already rejected it."
    )


@pytest.mark.parametrize("url", REAL_RECALLS)
def test_the_new_patterns_do_not_refuse_a_real_recall(url):
    is_generic = _canon_filters()
    assert not is_generic(url), (
        f"a real per-recall notice is being refused as generic: {url}")


def _sheet(name):
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    if name not in wb.sheetnames:                           # pragma: no cover
        wb.close()
        pytest.skip(f"no {name} sheet")
    values = list(wb[name].values)
    wb.close()
    hdr = [str(h) for h in values[0]]
    return [dict(zip(hdr, r)) for r in values[1:] if r]


@pytest.mark.parametrize("sheet", ("Recalls", "Pending", "Weekly_Review"))
def test_no_live_row_cites_an_import_alert(sheet):
    if openpyxl is None or not XLSX.exists():               # pragma: no cover
        pytest.skip("no workbook")
    bad = [str(r.get("URL")) for r in _sheet(sheet)
           if "cms_ia/" in str(r.get("URL") or "").lower()]
    assert not bad, (
        f"{sheet} cites an FDA import-alert page: {bad}\n"
        "The page names no recalled product, no lot and no hazard."
    )


def test_the_december_7_french_batch_is_in_the_register():
    """Each fiche is somewhere in the register — Recalls if the publish gate
    passed it, Pending if the gate is still holding it. Which of the two is
    the gate's business, not this test's."""
    if openpyxl is None or not XLSX.exists():               # pragma: no cover
        pytest.skip("no workbook")
    urls = {str(r.get("URL") or "").lower()
            for name in ("Recalls", "Pending")
            for r in _sheet(name)}
    missing = [f for f in QUEUED_FICHES
               if not any(f"/fiche-rappel/{f}/" in u for u in urls)]
    assert not missing, (
        f"fiche(s) {missing} queued on 2026-12-08 are in neither Recalls "
        f"nor Pending. Each was read on rappel.conso.gouv.fr that morning; "
        f"a row that silently fails to queue is a dedup-key defect."
    )


def test_fiche_24313_is_english_and_unstamped():
    if openpyxl is None or not XLSX.exists():               # pragma: no cover
        pytest.skip("no workbook")
    from pipeline._language import product_needs_english, detect_language
    rows = [r for r in _sheet("Recalls")
            if "/fiche-rappel/24313/" in str(r.get("URL") or "").lower()]
    assert rows, "fiche 24313 is no longer in Recalls"
    for r in rows:
        notes = str(r.get("Notes") or "")
        for stamp in CLEANUP_STAMPS:
            assert stamp not in notes, (
                f"fiche 24313 still carries {stamp}")
        assert not product_needs_english(str(r.get("Product") or "")), (
            f"fiche 24313 Product still reads as non-English: "
            f"{r.get('Product')!r}")
        assert detect_language(str(r.get("Reason") or "")) in (None, "en"), (
            f"fiche 24313 Reason still reads as non-English: "
            f"{r.get('Reason')!r}")
