"""Thursday sweep 2026-12-31: copy two curator corrections into Weekly_Review.

The curator corrects Recalls and Pending but cannot reach Weekly_Review, whose
copies kept the untranslated Product and the live cleanup stamp. Nothing else
moves; no row is added or deleted.
"""
from pathlib import Path

import openpyxl

XLSX = Path(__file__).resolve().parents[1] / "docs" / "data" / "recalls.xlsx"
FICHES = ("24540", "24537")
FIELDS = ("Product", "Reason", "Notes", "LastUpdated")


def main() -> int:
    wb = openpyxl.load_workbook(XLSX)
    rec, wr = wb["Recalls"], wb["Weekly_Review"]
    hr, hw = ([c.value for c in ws[1]] for ws in (rec, wr))

    def key(ws, h, r):
        url = str(ws.cell(r, h.index("URL") + 1).value or "")
        return next((f for f in FICHES if f"fiche-rappel/{f}/" in url), None)

    src = {key(rec, hr, r): r for r in range(2, rec.max_row + 1) if key(rec, hr, r)}
    done = 0
    for r in range(2, wr.max_row + 1):
        k = key(wr, hw, r)
        if k in src:
            for f in FIELDS:
                wr.cell(r, hw.index(f) + 1).value = rec.cell(src[k], hr.index(f) + 1).value
            done += 1
    if done != len(FICHES):
        raise SystemExit(f"mirrored {done} of {len(FICHES)}; nothing saved")
    wb.save(XLSX)
    print(f"Weekly_Review rows mirrored: {done}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
