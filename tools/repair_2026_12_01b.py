# -*- coding: utf-8 -*-
"""Daily-global review 2026-12-01 (b).

1. CAA rcl 36217 (Kagoshima Kumiai Shokuhin baked potato, glycoalkaloids
   222 ppm vs 200 ppm), MISSING from all five sheets; read on the CAA page
   and queued through add_manual_row.py.
2. The November social cards are re-rendered with the readable two-line
   layout (pipeline/build_monthly_social.py, 2026-12-01) and the new 9:16
   story card, so the files in docs/social are the ones that get posted.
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
ROWS_JSON = ROOT / "tools" / "rows_2026_12_01b.json"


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
        (ROOT / "tools" / "rows_2026_12_01b.json").read_text(encoding="utf-8"))}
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
            if "SUPERSEDED review 2026-12-01b" in _cur:
                continue
            _a.cell(_r, _col).value = ("[SUPERSEDED review 2026-12-01b — the row was re-read on "
                "the regulator's own notice on 2026-12-01 and published] ") + _cur
            if "Reviewed" in _h:
                _a.cell(_r, _h.index("Reviewed") + 1).value = "SUPERSEDED"
            _sup += 1
    _wb.save(XLSX)
    _wb.close()
    print(f"ARCHIVE_SUPERSEDED={_sup}")
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    subprocess.run([sys.executable, "-m", "pipeline.build_monthly_social",
                    "--summary", str(ROOT / "docs/data/monthly-summary-latest.json"),
                    "--out-dir", str(ROOT / "docs/social")],
                   cwd=str(ROOT), check=True)
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
