"""Outbreak check 2026-12-27 — two alerts published twice stay removed.

1. Aldi Suisse mini chicken breast fillets (Listeria, 2026-11-13): the FSVO
   RecallSwiss record Recalls/1191 and the FSVO public warning newnsb
   BRX4VP3-xxIP are one recall; only the RecallSwiss copy is published.
2. CFIA licence cancellation of Le Fromage au Village Inc. (2026-12-23):
   English and French pages are one action; only the English copy is
   published.
"""
from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"


def _published():
    import openpyxl
    from pipeline.merge_master import _normalize_url_for_dedup as norm

    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    rows = list(wb["Recalls"].values)
    wb.close()
    head = [str(h) for h in rows[0]]
    iu = head.index("URL")
    return norm, {norm(str(r[iu] or "")) for r in rows[1:]}


def test_aldi_suisse_listeria_recall_is_published_once():
    norm, urls = _published()
    a = norm("https://www.recallswiss.admin.ch/customer-access/#Recalls/1191")
    b = norm("https://www.blv.admin.ch/de/newnsb/BRX4VP3-xxIP")
    assert not (a in urls and b in urls), (
        "the Aldi Suisse Listeria recall of 2026-11-13 is published twice "
        "(RecallSwiss 1191 and FSVO warning BRX4VP3-xxIP)")


def test_cfia_licence_cancellation_is_published_once():
    norm, urls = _published()
    en = norm("https://inspection.canada.ca/en/inspection-and-enforcement/"
              "actions-taken/licences/fromage-au-village-inc-1")
    fr = norm("https://inspection.canada.ca/fr/inspection-application/"
              "mesures-prises/permis/fromage-au-village-inc-1")
    assert not (en in urls and fr in urls), (
        "the CFIA licence cancellation of Le Fromage au Village Inc. is "
        "published in both languages")
