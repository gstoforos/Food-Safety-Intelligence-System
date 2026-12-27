# -*- coding: utf-8 -*-
"""Morning fix 2026-12-27 — four defects, one fence each.

1. NINE LIVESTOCK-FEED ROWS WERE PUBLISHED AS HUMAN-FOOD RECALLS.
   RappelConso fiches 24471-24479, published 24/12/2026 for aflatoxin B1
   above the regulatory limit, are every one of them filed by the portal as

       Categorie        "Alimentation"
       Sous-categorie   "Aliments pour animaux d'elevage"

   and say on their own pages "Aliment destine a l'alimentation animale" or
   "Mais a destination de l'alimentation animale". Read one fiche at a time
   on rappel.conso.gouv.fr on 2026-12-27. AFTS-FSIS is a HUMAN-food register
   by the standing pet_food_out_of_scope rule of 2026-10-05.

   Every existing defence was vacuous. is_pet_food_product() reads Product,
   Company, Brand and Reason; is_pet_food_url() reads the URL slug. The
   Product is a stock code ("aa025522 - tradiponte perfo mi s25k"), the
   Reason is about aflatoxin, and the URL is /fiche-rappel/24479/interne, so
   nothing animal was ever in front of either. _PET_FOOD_RE is not at fault:
   hand it "Aliments pour animaux d'elevage" and it matches at once. The
   scraper's own skip list holds "animaux" and is matched against the
   TOP-LEVEL category only, which for livestock feed reads "Alimentation".
   The sub-category — the one place the portal states the scope — was read
   for a Product fallback and thrown away.

2. ONE RECALL PUBLISHED TWICE. MPI (NZ), Hutchinsons Limited, Arla Protein
   Pudding Vanilla Cookie 200 g, 2026-10-24, possible glass fragments, from
   both the per-recall page and the media release. W43 counted it twice.

3. TWENTY-ONE PUBLISHED ROWS CARRIED A LIVE "[needs cleanup: ...]" STAMP —
   the RappelConso batches of 23-24 December, published with the portal's
   French Product and Reason.

4. FOUR IN-SCOPE RECALLS ARCHIVED AS "not a microbial pathogen", because
   this guard and merge_master answered the same question from two different
   vocabularies. See _url_guard._IN_SCOPE_HAZARD_REASON.
"""
from __future__ import annotations

import importlib.util
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:                               # pragma: no cover
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
FEED_FICHES = tuple(str(n) for n in range(24471, 24480))


def _rappelconso():
    spec = importlib.util.spec_from_file_location(
        "_rc_2026_12_27", ROOT / "scrapers" / "europe_eu" / "rappelconso.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ── DEFECT 1 — the regulator's own sub-category ──────────────────────────

def test_the_sub_category_the_portal_published_is_read_as_animal_feed():
    """The exact string on all nine fiches."""
    rc = _rappelconso()
    assert rc._is_animal_feed_subcategory("Aliments pour animaux d'\u00e9levage")
    assert rc._is_animal_feed_subcategory("Alimentation animale")


@pytest.mark.parametrize("subcat", [
    "Viandes", "Plats pr\u00e9par\u00e9s", "Lait et produits laitiers",
    "Fruits et l\u00e9gumes", "Produits de la mer", "Epicerie sal\u00e9e", "",
])
def test_a_human_food_sub_category_is_never_skipped(subcat):
    """A skip list may not cost a food row. Measured over the portal's own
    food sub-categories."""
    assert not _rappelconso()._is_animal_feed_subcategory(subcat)


def test_the_top_level_category_of_livestock_feed_is_still_food():
    """Why the existing skip never fired: the nine fiches are 'Alimentation'
    at the top level, and that must keep passing."""
    rc = _rappelconso()
    assert not rc._is_non_food_category("Alimentation")


def test_the_publish_gate_refuses_a_row_the_regulator_calls_animal_feed():
    from pipeline._publish_gate import publish_blockers
    row = {
        "Date": "2026-12-24", "Source": "RappelConso (FR)",
        "Company": "Evialis", "Brand": "Evialis",
        "Product": "Laying-hen feed, 25 kg sack",
        "Pathogen": "Aflatoxin",
        "Reason": "Aflatoxin B1 content above the regulatory limit",
        "Class": "Voluntary", "Country": "France", "Region": "Europe",
        "Tier": "2", "Outbreak": "0",
        "URL": "https://rappel.conso.gouv.fr/fiche-rappel/24479/interne",
        "Notes": "[sous-categorie: Aliments pour animaux d'elevage]",
    }
    blockers = publish_blockers(row)
    assert any("animal feed" in b for b in blockers), blockers
    # the same row with a food sub-category passes the gate
    row["Notes"] = "[sous-categorie: Viandes]"
    assert publish_blockers(row) == [], publish_blockers(row)


def test_the_scraper_records_the_sub_category_for_the_gate_to_read():
    """The gate can only read what the scraper writes."""
    src = (ROOT / "scrapers" / "europe_eu" / "rappelconso.py").read_text(
        encoding="utf-8")
    assert "[sous-categorie: %s]" in src, (
        "the scraper no longer records the regulator's own sub-category, so "
        "pipeline/_publish_gate._animal_feed_blockers has nothing to read")


@pytest.mark.skipif(not XLSX.exists(), reason="workbook not present")
def test_no_animal_feed_fiche_is_published():
    openpyxl = pytest.importorskip("openpyxl")
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    for sheet in ("Recalls", "Weekly_Review"):
        ws = wb[sheet]
        rows = list(ws.iter_rows(values_only=True))
        hdr = list(rows[0])
        iu = hdr.index("URL")
        live = [str(r[iu]) for r in rows[1:]
                if r[iu] and any("fiche-rappel/%s" % f in str(r[iu])
                                 for f in FEED_FICHES)]
        assert live == [], (
            "%s still carries RappelConso livestock-feed fiches: %s"
            % (sheet, live))


# ── DEFECT 2 — one recall, one row ───────────────────────────────────────

@pytest.mark.skipif(not XLSX.exists(), reason="workbook not present")
def test_the_mpi_media_release_copy_is_not_published():
    openpyxl = pytest.importorskip("openpyxl")
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    ws = wb["Recalls"]
    rows = list(ws.iter_rows(values_only=True))
    hdr = list(rows[0])
    iu, ip = hdr.index("URL"), hdr.index("Product")
    urls = [str(r[iu] or "") for r in rows[1:]]
    assert not [u for u in urls
                if "media-releases/arla-protein-pudding" in u], (
        "MPI's media release for the Arla Protein Pudding recall is "
        "published beside MPI's own per-recall page for it")
    # and MPI's own recall survives, as exactly one row. Other regulators'
    # recalls of the same product are their own recalls and stay: GIS (PL)
    # published one on 2026-11-09 and it is not this one.
    isrc = hdr.index("Source")
    keep = [r for r in rows[1:]
            if str(r[isrc] or "").startswith("MPI")
            and "Arla Protein Pudding Vanilla Cookie" in str(r[ip] or "")]
    assert len(keep) == 1, (
        "MPI's recall must survive as exactly one row, found %d" % len(keep))


# ── DEFECT 3 — nothing published carries a cleanup stamp ─────────────────

@pytest.mark.skipif(not XLSX.exists(), reason="workbook not present")
def test_no_live_row_carries_a_cleanup_stamp():
    openpyxl = pytest.importorskip("openpyxl")
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    offenders = []
    for sheet in ("Recalls", "Weekly_Review"):
        ws = wb[sheet]
        rows = list(ws.iter_rows(values_only=True))
        hdr = list(rows[0])
        inn, ip = hdr.index("Notes"), hdr.index("Product")
        for n, r in enumerate(rows[1:], start=2):
            if re.search(r"\[needs cleanup[^\]]*\]", str(r[inn] or "")):
                offenders.append((sheet, n, str(r[ip])[:60]))
    assert offenders == [], offenders


# ── DEFECT 4 — one question, one vocabulary ──────────────────────────────

#: The verdict column of each row reviewer 1 discarded in the five days to
#: 2026-12-27, with the authority host the row was holding at the time.
MEASURED_REFUSALS = [
    ("https://www.recallswiss.admin.ch/customer-access/#Recalls/1225",
     "URL agent: Hazard is a health risk due to heavy metals, not a "
     "microbial pathogen"),
    ("https://rappel.conso.gouv.fr/fiche-rappel/24465/interne",
     "URL agent: Hazard is THC, not a microbial pathogen"),
    ("https://rappel.conso.gouv.fr/fiche-rappel/24464/interne",
     "URL agent: Presence of THC, not a microbial pathogen"),
    ("https://www.nvwa.nl/actueel/nieuws/2026/12/23/x",
     "URL agent: The hazard is chemical contamination (cadmium) and not a "
     "microbial pathogen."),
]


@pytest.mark.parametrize("url,why", MEASURED_REFUSALS)
def test_every_measured_in_scope_rejection_is_refused(url, why):
    from pipeline._url_guard import reject_refusal
    assert reject_refusal({"URL": url}, why) != "", why


@pytest.mark.parametrize("why", [
    # Content verdicts that are reviewer 1's to make, and stay so.
    "URL agent: Hazard is a labelling error, not a microbial pathogen",
    "URL agent: The hazard is an undeclared allergen, not a microbial pathogen",
    "policy 2026-07-29 (allergen-only out of scope)",
    "pet_food_out_of_scope - CBD oil for cats and dogs",
    "animal_feed_out_of_scope - AFTS-FSIS is a HUMAN-food register",
    "URL agent: undeclared additive",
    "URL agent: the notice is a shelf-life extension, not a hazard",
    "duplicate: Version 2 of a recall already PUBLISHED in Recalls",
])
def test_a_content_verdict_still_passes_through(why):
    from pipeline._url_guard import reject_refusal
    url = "https://rappel.conso.gouv.fr/fiche-rappel/24465/interne"
    assert reject_refusal({"URL": url}, why) == "", why


def test_the_two_gates_answer_the_hazard_question_from_one_list():
    """The guard and the re-promotion gate must not drift apart again.

    Every hazard merge_master treats as in-scope has to make reject_refusal
    fire when it is offered as the ground for a 'not a microbial pathogen'
    rejection, on an authority URL. That is the property; the shared list is
    only how it is currently met.
    """
    from pipeline.merge_master import _NON_MICROBIAL_IN_SCOPE_HAZARDS
    from pipeline._url_guard import reject_refusal
    url = "https://rappel.conso.gouv.fr/fiche-rappel/24465/interne"
    missed = [h for h in _NON_MICROBIAL_IN_SCOPE_HAZARDS
              if reject_refusal(
                  {"URL": url},
                  "URL agent: The hazard is %s, not a microbial pathogen" % h
              ) == ""]
    assert missed == [], (
        "merge_master treats these hazards as in scope but reject_refusal "
        "would let reviewer 1 discard a row on them: %s" % missed)


def test_a_news_host_is_still_the_reviewer_s_to_reject():
    """The widening must not reach a row with nothing to contradict it."""
    from pipeline._url_guard import reject_refusal
    assert reject_refusal(
        {"URL": "https://www.foodsafetynews.com/2026/12/x/"},
        "URL agent: Hazard is THC, not a microbial pathogen") == ""


# ── the necklace the widening would otherwise have let through ───────────

def test_a_jewellery_warning_is_not_a_food_recall():
    from pipeline._publish_gate import publish_blockers
    row = {
        "Date": "2026-12-23", "Source": "NVWA (NL)",
        "Company": "Action Nederland B.V.", "Brand": "Action",
        "Product": "Goudkleurige Slangenketting",
        "Pathogen": "Cadmium", "Reason": "Cadmium above the legal limit",
        "Class": "Voluntary", "Country": "Netherlands", "Region": "Europe",
        "Tier": "2", "Outbreak": "0",
        "URL": "https://www.nvwa.nl/actueel/nieuws/2026/12/23/"
               "veiligheidswaarschuwing-goudkleurige-slangenketting",
        "Notes": "",
    }
    assert any("worn accessory" in b for b in publish_blockers(row)), \
        publish_blockers(row)


@pytest.mark.parametrize("product", [
    "Pink pepper (Pimienta Rosa), 32 g pack",
    "Mackerel fillets (filets de maquereaux)",
    "Coconut confectionery",
    "Extra virgin olive oil, picantona, 250 ml glass bottle",
    "Veal blanquette (blanquette de veau), 2-portion and 4-portion",
])
def test_a_food_is_never_read_as_a_worn_accessory(product):
    """Measured over the Products this pass published today."""
    from pipeline._publish_gate import _non_food_worn_item_blockers
    got = _non_food_worn_item_blockers({"Product": product, "URL": ""})
    assert got == [], (product, got)


@pytest.mark.skipif(not XLSX.exists(), reason="workbook not present")
def test_the_worn_item_list_flags_nothing_already_published():
    """The file's own convention: show the new list fires on no published
    row. A FUTURE row it flags is a row that does not belong here."""
    openpyxl = pytest.importorskip("openpyxl")
    from pipeline._publish_gate import _non_food_worn_item_blockers
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    ws = wb["Recalls"]
    rows = list(ws.iter_rows(values_only=True))
    hdr = list(rows[0])
    ip, iu = hdr.index("Product"), hdr.index("URL")
    offenders = [str(r[ip])[:70] for r in rows[1:]
                 if _non_food_worn_item_blockers(
                     {"Product": r[ip] or "", "URL": r[iu] or ""})]
    assert offenders == [], offenders
