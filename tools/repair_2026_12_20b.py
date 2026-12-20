"""Daily-global and outbreak-check review 2026-12-20 (b).

1. BVL (DE) lebensmittelwarnung.de 14.12.2026, SCHANI Chilli Powder – Extra
   Hot, clothianidin and thiamethoxam: wrongly archived in Weekly_Rejected as
   "No matching hazard category" (the notice says Insektizide). Read on the
   regulator's page, queued through add_manual_row.py; the archive copy is
   annotated SUPERSEDED. The AGES/AFSCA/NVWA legs of the same news item stay
   rejected (no notice in those countries).
2. RASFF outbreak flags set by the search extractors' word match: every RASFF
   Window row carrying Outbreak=1 with the machine Reason "<hazard> — outbreak"
   is reset to Outbreak=0, the suffix removed from Reason, and the change noted.
   No case is named on any of these notices as read by any review; George's
   rule is a flag only when the link is confirmed. Rows whose outbreak was set
   by a reviewer (Reason naming the cases, e.g. RASFF 2026.4285 botulism) are
   left alone.
3. AESAN 2026_94_amp is dated 18/12/2026 on AESAN's own page; the register
   carried 2026-12-19, the date of the news item that found it.
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"
ROWS_JSON = ROOT / "tools" / "rows_2026_12_20b.json"
TAG = "review 2026-12-20b"
SUFFIX = " — outbreak"
DEFLAG_NOTE = ("[outbreak-check 2026-12-20: Outbreak 1 -> 0. The flag came from the "
               "search extractor's word match on the RASFF Window page, not from a "
               "case named on the notice; a flag is set only when the link is confirmed]")
AMP = "aesan.gob.es/alertas/2026_94_amp"


def _queue_and_supersede() -> None:
    proc = subprocess.run([sys.executable, str(ROOT / "tools" / "add_manual_row.py"), str(ROWS_JSON)],
                          cwd=str(ROOT), capture_output=True, text=True)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    if proc.returncode != 0:
        raise SystemExit(f"add_manual_row exited {proc.returncode}")


def main() -> int:
    _queue_and_supersede()
    import openpyxl
    from pipeline.merge_master import _normalize_url_for_dedup as _k
    urls = {_k(r["URL"]) for r in json.loads(ROWS_JSON.read_text(encoding="utf-8"))}
    wb = openpyxl.load_workbook(XLSX)
    sup = deflag = redate = 0
    for name in ("Weekly_Rejected", "Rejected"):
        if name not in wb.sheetnames:
            continue
        a = wb[name]
        h = [c.value for c in a[1]]
        col = next((h.index(c) + 1 for c in ("RejectionReason", "RejectReason") if c in h), None)
        if col is None or "URL" not in h:
            continue
        for r in range(2, a.max_row + 1):
            if _k(str(a.cell(r, h.index("URL") + 1).value or "")) not in urls:
                continue
            cur = str(a.cell(r, col).value or "")
            if TAG in cur:
                continue
            a.cell(r, col).value = (f"[SUPERSEDED {TAG} — re-read on the regulator's own notice "
                                    "on 2026-12-20 and queued for publication] ") + cur
            if "Reviewed" in h:
                a.cell(r, h.index("Reviewed") + 1).value = "SUPERSEDED"
            sup += 1
    for name in ("Recalls", "Pending", "Weekly_Review"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if not all(c in h for c in ("URL", "Outbreak", "Reason")):
            continue
        cu, co, cr = (h.index(c) + 1 for c in ("URL", "Outbreak", "Reason"))
        cn = h.index("Notes") + 1 if "Notes" in h else None
        cd = h.index("Date") + 1 if "Date" in h else None
        for r in range(2, ws.max_row + 1):
            url = str(ws.cell(r, cu).value or "")
            reason = str(ws.cell(r, cr).value or "")
            if ("rasff-window" in url and str(ws.cell(r, co).value) in ("1", "1.0", "True")
                    and reason.endswith(SUFFIX)):
                ws.cell(r, co).value = 0
                ws.cell(r, cr).value = reason[: -len(SUFFIX)]
                if cn:
                    ws.cell(r, cn).value = (str(ws.cell(r, cn).value or "") + " " + DEFLAG_NOTE).strip()
                if "Tier" in h and "Pathogen" in h:
                    from pipeline.daily_recall_search import assign_tier
                    ws.cell(r, h.index("Tier") + 1).value = assign_tier(
                        str(ws.cell(r, h.index("Pathogen") + 1).value or ""), 0)
                deflag += 1
                print(f"  {name}:{r}: outbreak flag cleared ({url[-6:]})")
            if cd and AMP in url and str(ws.cell(r, cd).value) == "2026-12-19":
                ws.cell(r, cd).value = "2026-12-18"
                if cn:
                    ws.cell(r, cn).value = (str(ws.cell(r, cn).value or "") +
                        " [review 2026-12-20: Date 2026-12-19 -> 2026-12-18, the date on AESAN's own page; "
                        "2026-12-19 was the discovering news item's date]").strip()
                redate += 1
    wb.save(XLSX)
    wb.close()
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"ARCHIVE_SUPERSEDED={sup} OUTBREAK_CLEARED={deflag} AMP_REDATED={redate}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
