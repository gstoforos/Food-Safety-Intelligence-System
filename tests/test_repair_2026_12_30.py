"""Repair 2026-12-30: five RappelConso fiches translated; the fish-soup jar
(fiche 24533) recorded as loss of commercial sterility, not Listeria."""
from pathlib import Path

import openpyxl

XLSX = Path(__file__).resolve().parent.parent / "docs" / "data" / "recalls.xlsx"
FICHES = ("24509", "24533", "24519", "24524", "24499")


def _rows():
    wb = openpyxl.load_workbook(XLSX, read_only=True)
    for name in ("Recalls", "Weekly_Review", "Pending"):
        if name not in wb.sheetnames:
            continue
        it = wb[name].iter_rows(values_only=True)
        h = next(it)
        for r in it:
            d = dict(zip(h, r))
            u = str(d.get("URL") or "")
            if any(f"fiche-rappel/{f}/" in u for f in FICHES):
                yield name, d


def test_no_stamp_left_and_originals_kept():
    for name, d in _rows():
        notes = str(d.get("Notes") or "")
        assert "[needs cleanup:" not in notes, (name, d.get("URL"))
        assert "translated 2026-12-30" in notes, (name, d.get("URL"))


def test_fish_soup_is_loss_of_commercial_sterility():
    hits = [d for _, d in _rows() if "fiche-rappel/24533/" in str(d.get("URL"))]
    for d in hits:
        assert str(d.get("Pathogen", "")).startswith("Loss of commercial sterility")
        if "Tier" in d and d["Tier"] is not None:
            assert int(d["Tier"]) == 3
