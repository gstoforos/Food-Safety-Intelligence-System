# -*- coding: utf-8 -*-
"""Review 2026-11-30 (b) — a leaked FDA table label in a published Brand.

Recalls held FDA 2026-11-23, Prime Food Processing LLC, Dried Herring Fish
(uneviscerated, Clostridium botulinum) with Brand "Brand Name(s) No Brand":
the FDA page's details-table label read into the value. The row was ranked
#4 in the W48 weekly briefing. Its sister row (dried croaker, same firm,
same day) carries Brand "No Brand", which is what the FDA table states.

Only the label is removed; no other field changes. The writer now strips
such labels itself (merge_master._FDA_FIELD_LABEL).
"""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"
BAD = "Brand Name(s) No Brand"
GOOD = "No Brand"


def main() -> int:
    wb = openpyxl.load_workbook(XLSX)
    n = 0
    for name in ("Recalls", "Pending", "Weekly_Review"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if "Brand" not in h:
            continue
        col = h.index("Brand") + 1
        for r in range(2, ws.max_row + 1):
            if str(ws.cell(r, col).value or "").strip() == BAD:
                ws.cell(r, col).value = GOOD
                n += 1
                print(f"  {name}:{r}: Brand -> {GOOD!r}")
    wb.save(XLSX)
    wb.close()
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"BRAND_LABEL_FIXED={n}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
