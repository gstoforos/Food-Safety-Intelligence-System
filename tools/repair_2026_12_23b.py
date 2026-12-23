"""Daily-global review 2026-12-23 (b), every row read on the regulator's own page:

* TFDA (TW) border non-compliance pages of 2026-12-22 (ids 6343, 6344, 6346,
  6347, 6350, 6351, 6352): unauthorized additives (cyclamate, propionic acid),
  pesticide residues and ethylene oxide. No TFDA per-record page had ever been
  captured; ids 6345 and 6348 returned a server error and are not added, id 6349
  is a food-contact article (out of scope).
* GIS (PL) bitter apricot kernels "Tola", hydrogen cyanide — wrongly archived
  as "not a microbial pathogen"; natural toxins are in the printed scope.

Queued through tools/add_manual_row.py (rows_2026_12_23b.json); archive copies
annotated SUPERSEDED.
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"
ROWS_JSON = ROOT / "tools" / "rows_2026_12_23b.json"
TAG = "daily-global review 2026-12-23"
FIELDS = ("Date", "Source", "Company", "Brand", "Product", "Pathogen", "Reason",
          "Class", "Country", "Region", "Outbreak", "URL", "Notes")


def _k(u) -> str:
    return re.sub(r"^https?://(www\.)?", "", str(u or "").strip().rstrip("/").lower())


def main() -> int:
    import openpyxl
    rows = json.loads(ROWS_JSON.read_text(encoding="utf-8"))
    by_url = {_k(r["URL"]): r for r in rows}

    wb = openpyxl.load_workbook(XLSX)
    pend = wb["Pending"]
    h = [c.value for c in pend[1]]
    reset = set()
    for r in range(2, pend.max_row + 1):
        u = _k(pend.cell(r, h.index("URL") + 1).value)
        if u in by_url and u not in reset:
            src = by_url[u]
            for f in FIELDS:
                if f in h:
                    pend.cell(r, h.index(f) + 1).value = src.get(f, "")
            if "Status" in h:
                pend.cell(r, h.index("Status") + 1).value = "pending"
            reset.add(u)
            print(f"  Pending:{r}: re-set from the audited notice ({u[-50:]})")
    wb.save(XLSX)
    wb.close()

    rest = [r for r in rows if _k(r["URL"]) not in reset]
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False,
                                     encoding="utf-8") as f:
        json.dump(rest, f, ensure_ascii=False)
        tmp = f.name
    proc = subprocess.run([sys.executable, str(ROOT / "tools" / "add_manual_row.py"), tmp,
                           # Every row was read on the regulator's own notice by the
                           # audit (see Notes); one archive verdict (CFS 2026_624,
                           # pistachio butter) was bookkeeping, not a reading.
                           "--override-terminal"],
                          cwd=str(ROOT), capture_output=True, text=True)
    sys.stdout.write(proc.stdout[-6000:])
    sys.stderr.write(proc.stderr[-6000:])
    if proc.returncode != 0:
        raise SystemExit(f"add_manual_row exited {proc.returncode}")

    wb = openpyxl.load_workbook(XLSX)
    sup = 0
    for name in ("Weekly_Rejected", "Rejected"):
        if name not in wb.sheetnames:
            continue
        a = wb[name]
        ah = [c.value for c in a[1]]
        col = next((ah.index(c) + 1 for c in ("RejectionReason", "RejectReason")
                    if c in ah), None)
        if col is None or "URL" not in ah:
            continue
        for r in range(2, a.max_row + 1):
            if _k(a.cell(r, ah.index("URL") + 1).value) not in by_url:
                continue
            cur = str(a.cell(r, col).value or "")
            if TAG in cur:
                continue
            a.cell(r, col).value = (f"[SUPERSEDED {TAG} — read on the regulator's own "
                                    "notice and queued for publication] ") + cur
            if "Reviewed" in ah:
                a.cell(r, ah.index("Reviewed") + 1).value = "SUPERSEDED"
            sup += 1
    wb.save(XLSX)
    wb.close()
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"DAILY-GLOBAL rows={len(rows)} pending_reset={len(reset)} archive_superseded={sup}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
