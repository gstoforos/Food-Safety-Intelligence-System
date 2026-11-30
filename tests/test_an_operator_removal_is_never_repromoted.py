"""A row an operator removed from Recalls must not come back on its own
(nightly operator review 2026-11-30).

ANSA (MD) "Swordfish" was removed by review 2026-11-29d: the cited notice is
two screenshot images, so nothing on the row was read from the regulator.
The next day's promote re-published it unchanged, because the archive row's
Notes still carried its own earlier "[re-promotion allowed ... No matching
hazard category ...]" stamp and merge_master read that as a repairable
defect. promote_gate_passing then stamped the operator's verdict as
"records NO reason".
"""
from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"


def test_merge_master_vetoes_repromotion_of_an_operator_removal():
    src = (ROOT / "pipeline" / "merge_master.py").read_text(encoding="utf-8")
    veto = src.find('"removed from recalls", "un-published by"')
    assert veto != -1, "the operator-removal veto is gone from merge_master"
    story = src.find("if _repromote_ok:\n                # Each exception tells")
    assert story != -1 and veto < story, (
        "the veto must run AFTER every exception and BEFORE the re-promotion "
        "is stamped")


def test_an_operator_removal_counts_as_a_verdict():
    src = (ROOT / "pipeline" / "promote_gate_passing.py").read_text(encoding="utf-8")
    assert '"removed from recalls"' in src, (
        "supersede sweep would again call an operator removal 'no reason'")


def test_no_published_url_carries_an_unsuperseded_operator_removal():
    import openpyxl
    from pipeline.merge_master import _normalize_url_for_dedup as norm

    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    removed = {}
    rows = list(wb["Rejected"].values)
    head = [str(h) for h in rows[0]]
    iu, iw = head.index("URL"), head.index("RejectReason")
    for r in rows[1:]:
        text = str(r[iw] or "")
        low = text.lower()
        if "removed from recalls" in low and "superseded" not in low:
            u = norm(str(r[iu] or ""))
            if u:
                removed[u] = text[:160]
    rows = list(wb["Recalls"].values)
    head = [str(h) for h in rows[0]]
    iu = head.index("URL")
    wb.close()
    back = [(r[iu], removed[norm(str(r[iu] or ""))]) for r in rows[1:]
            if norm(str(r[iu] or "")) in removed]
    assert not back, f"published again after an operator removal: {back[:3]}"
