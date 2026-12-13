"""Outbreak check 2026-12-13 — a plain "duplicate:" verdict must hold.

RappelConso fiche 24321 (Version 2 of fiche réf. 2026-12-0086) was archived
by the morning fix 2026-12-10 as "duplicate: … already PUBLISHED in Recalls
under fiche 24314" and re-promoted the same day by the reachability
exception, because the duplicate veto only matched the token
duplicate_of_published_recall. The check removed 24321 again, as the
morning fix had decided (tests/test_morning_fix_2026_12_10.py).
"""
from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"


def test_merge_master_vetoes_a_plain_duplicate_verdict():
    src = (ROOT / "pipeline" / "merge_master.py").read_text(encoding="utf-8")
    veto = src.find('re.search(r":\\s*\\[?\\s*duplicate\\b", _verdict_head)')
    assert veto != -1, "the plain duplicate-verdict veto is gone from merge_master"
    story = src.find("if _repromote_ok:\n                # Each exception tells")
    assert story != -1 and veto < story


def test_one_rappelconso_recall_is_published_once():
    import openpyxl
    from pipeline.merge_master import _normalize_url_for_dedup as norm

    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    rows = list(wb["Recalls"].values)
    wb.close()
    head = [str(h) for h in rows[0]]
    iu = head.index("URL")
    urls = {norm(str(r[iu] or "")) for r in rows[1:]}
    v1 = norm("https://rappel.conso.gouv.fr/fiche-rappel/24314/interne")
    v2 = norm("https://rappel.conso.gouv.fr/fiche-rappel/24321/interne")
    assert not (v1 in urls and v2 in urls), (
        "fiche réf. 2026-12-0086 is published twice (24314 and 24321)")
