# -*- coding: utf-8 -*-
"""Daily-global review 2026-12-08 (b).

1. Two CAA (JP) recalls MISSING from all five sheets, read on the CAA pages and
   queued through add_manual_row.py: rcl 36253 Fuji-Izu cooperative Mikuriya
   soba (mold) and rcl 36255 JA Aichi Mikawa turnips (etofenprox 0.13 vs
   0.01 ppm).
2. Pending holds GIS (PL) 2026-12-07 "lead migration from dinner plates" — a
   food-contact article, not a food (scope rule R1), advanced to
   pending_gap_v2 by the url agent. It leaves the queue with one archive row
   in Rejected recording the verdict. Nothing is deleted from an archive.
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"
ROWS_JSON = ROOT / "tools" / "rows_2026_12_08b.json"


PLATES = "migracja-olowiu-z-talerzy-obiadowych"
PLATES_REASON = ("daily-global review 2026-12-08: OUT OF SCOPE (R1) — GIS public "
                 "warning on lead migration from dinner plates, a food-contact "
                 "article, not a food. Advanced to pending_gap_v2 without the "
                 "scope gate being applied.")


def _archive_plates() -> None:
    import openpyxl
    wb = openpyxl.load_workbook(XLSX)
    ws = wb["Pending"]
    head = [c.value for c in ws[1]]
    ucol = head.index("URL") + 1
    hit = [r for r in range(2, ws.max_row + 1)
           if PLATES in str(ws.cell(r, ucol).value or "")]
    if hit and "Rejected" in wb.sheetnames:
        arch = wb["Rejected"]
        ahead = [c.value for c in arch[1]]
        for r in hit:
            src = {h: ws.cell(r, i + 1).value for i, h in enumerate(head)}
            out = []
            for h in ahead:
                if h in ("RejectReason", "RejectionReason"):
                    out.append(PLATES_REASON)
                elif h == "RejectedBy":
                    out.append("daily-global review 2026-12-08")
                elif h in ("RejectedAt", "Week_Added"):
                    out.append("2026-12-08")
                elif h == "Status":
                    out.append("rejected")
                elif h == "Reviewed":
                    out.append("Y")
                else:
                    out.append(src.get(h, ""))
            arch.append(out)
        for r in reversed(hit):
            ws.delete_rows(r, 1)
    wb.save(XLSX)
    wb.close()
    print(f"PLATES_ARCHIVED={len(hit)}")


def main() -> int:
    proc = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "add_manual_row.py"), str(ROWS_JSON),
],
        cwd=str(ROOT), capture_output=True, text=True)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    if proc.returncode != 0:
        raise SystemExit(f"add_manual_row exited {proc.returncode}")
    import json as _json
    import openpyxl
    from pipeline.merge_master import _normalize_url_for_dedup as _k
    _urls = {_k(r["URL"]) for r in _json.loads(
        (ROOT / "tools" / "rows_2026_12_08b.json").read_text(encoding="utf-8"))}
    _wb = openpyxl.load_workbook(XLSX)
    _sup = 0
    for _name in ("Weekly_Rejected", "Rejected"):
        if _name not in _wb.sheetnames:
            continue
        _a = _wb[_name]
        _h = [c.value for c in _a[1]]
        _col = next((_h.index(c) + 1 for c in ("RejectionReason", "RejectReason") if c in _h), None)
        if _col is None or "URL" not in _h:
            continue
        for _r in range(2, _a.max_row + 1):
            if _k(str(_a.cell(_r, _h.index("URL") + 1).value or "")) not in _urls:
                continue
            _cur = str(_a.cell(_r, _col).value or "")
            if "SUPERSEDED review 2026-12-08b" in _cur:
                continue
            _a.cell(_r, _col).value = ("[SUPERSEDED review 2026-12-08b — the row was re-read on "
                "the regulator's own notice on 2026-12-01 and published] ") + _cur
            if "Reviewed" in _h:
                _a.cell(_r, _h.index("Reviewed") + 1).value = "SUPERSEDED"
            _sup += 1
    _wb.save(XLSX)
    _wb.close()
    print(f"ARCHIVE_SUPERSEDED={_sup}")
    from pipeline.merge_master import mirror_json_from_xlsx
    _archive_plates()
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
