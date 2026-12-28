"""Operator rulings of 2026-12-27 (tools/repair_2026_12_27c.py and code)."""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"


@pytest.fixture(scope="module")
def wb():
    return openpyxl.load_workbook(XLSX, read_only=True)


def _rows(wb, name):
    ws = wb[name]
    it = ws.iter_rows(values_only=True)
    h = next(it)
    return [dict(zip(h, r)) for r in it]


# 1. Italian pest notices are pest recalls, not allergen recalls
def test_droppings_in_italian_are_a_pest_hazard_not_an_allergen():
    from pipeline.gap_finder.rules import classify
    for text in (
        "Escrementi di topo e allergeni non dichiarati, scatta l'allerta "
        "del Ministero della Salute per il panettone Eurospin e i dolci di "
        "Natale Al Montaz",
        "possibile contaminazione biologica da escrementi di topo",
        "Mäusekot im Produkt", "présence de déjections de rongeurs",
        "excrementos de roedores",
    ):
        c = classify(reason=text)
        assert c.category == "pest", (text, c)


# 3. Rejected Status holds only values code reads
def test_rejected_status_values_are_ones_the_code_reads(wb):
    allowed = {None, "rejected", "SUPERSEDED", "DUPLICATE", "UPHELD"}
    bad = {r["Status"] for r in _rows(wb, "Rejected")} - allowed
    assert not bad, bad


# 5. Lithium is out of scope, and the Biomed row is not published
def test_lithium_is_not_in_scope_and_not_published(wb):
    from pipeline._publish_gate import classify_hazard
    from tools import alert_vocab as av
    assert "chemical" not in classify_hazard("Lithium exceeding limit")
    assert not any("lithium" in t for v in av.PATHOGEN.values() for t in v)
    for name in ("Recalls", "Weekly_Review", "Pending"):
        assert not [r for r in _rows(wb, name)
                    if "litio" in str(r.get("URL") or "").lower()], name


# 6. The guard reads the hazard in the regulator's language, as whole words
@pytest.mark.parametrize("why,expected", [
    ("URL agent: The hazard is undeclared allergen (Blei) and not a "
     "microbial pathogen.", True),
    ("Hazard is plomb, not a microbial pathogen", True),
    ("Not a microbial pathogen: muffa visibile", True),
    ("Das Produkt bleibt im Handel; not a microbial pathogen", False),
    ("Hazard is undeclared milk, not a microbial pathogen", False),
])
def test_guard_reads_foreign_hazard_words(why, expected):
    from pipeline._url_guard import in_scope_hazard_reason
    assert in_scope_hazard_reason(why) is expected


def test_both_gates_share_one_matcher():
    from pipeline import merge_master as mm
    why = "The hazard is undeclared allergen (Blei) and not a microbial pathogen."
    assert mm.names_non_microbial_in_scope_hazard(why)


# 6. No published row cites a news site in place of its regulator
def test_no_published_row_cites_a_host_its_source_does_not_own(wb):
    from pipeline.verify_urls import structural_findings
    bad = []
    for r in _rows(wb, "Recalls"):
        f = [x for x in structural_findings(r) if "does not belong" in x
             or "landing page" in x]
        if f:
            bad.append((r["Date"], r["Source"], r["URL"]))
    assert not bad, bad


# 7. One CFIA recall, one row, on CFIA's original published date
def test_cfia_ra_83051_is_one_row_dated_its_original_publication(wb):
    rows = [r for r in _rows(wb, "Recalls")
            if "fromage-au-village" in str(r.get("URL") or "").lower()]
    assert len(rows) == 1, [(r["Date"], r["URL"]) for r in rows]
    assert str(rows[0]["Date"])[:10] == "2026-12-05"
    assert "Taïga" in str(rows[0]["Brand"])


# The 2026-12-27 resurrection: a row-merge from a stale workbook put nine
# archived feed rows back into Weekly_Review.
def test_row_merge_does_not_resurrect_archived_weekly_review_rows(tmp_path):
    import openpyxl as ox
    from pipeline.xlsx_merge import merge_xlsx_with_remote
    H = ["Date", "Source", "Company", "Brand", "Product", "Pathogen", "Reason",
         "Class", "Country", "Region", "Tier", "Outbreak", "URL", "Notes"]
    WRH = H + ["DateAdded", "LastUpdated", "LastChecked", "Week_Added", "Reviewed"]
    RJH = H + ["ScrapedAt", "Status", "RejectedBy", "RejectedAt", "RejectReason"]
    feed = ["2026-12-24", "RappelConso (FR)", "X", "", "feed", "Aflatoxin",
            "", "", "France", "Europe", 1, 0, "https://rappel.conso.gouv.fr/fiche-rappel/24479/interne", ""]
    keep = ["2026-12-24", "FDA", "Y", "", "p", "Listeria", "", "", "United States",
            "North America", 1, 0, "https://www.fda.gov/x", ""]

    def book(path, wr_rows, rj_rows):
        wb = ox.Workbook()
        ws = wb.active; ws.title = "Recalls"; ws.append(H); ws.append(keep)
        p = wb.create_sheet("Pending"); p.append(H + ["ScrapedAt", "Status", "RejectedBy"])
        w = wb.create_sheet("Weekly_Review"); w.append(WRH)
        for r in wr_rows:
            w.append(r + [""] * 5)
        wj = wb.create_sheet("Weekly_Rejected"); wj.append(H)
        rj = wb.create_sheet("Rejected"); rj.append(RJH)
        for r in rj_rows:
            rj.append(r + ["", "rejected", "t", "2026-12-27", "feed"])
        wb.create_sheet("NEWS").append(["Title"])
        wb.save(path)

    remote = tmp_path / "remote.xlsx"; ours = tmp_path / "ours.xlsx"
    book(remote, [keep], [feed])          # operator removed + archived it
    book(ours, [keep, feed], [])          # stale writer still has it
    out = tmp_path / "out.xlsx"
    merge_xlsx_with_remote(remote, ours, out)
    wb = ox.load_workbook(out, read_only=True)
    urls = [r[12] for r in wb["Weekly_Review"].iter_rows(min_row=2, values_only=True)]
    assert not any("24479" in str(u) for u in urls), urls
