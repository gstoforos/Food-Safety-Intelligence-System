"""Backfill audit 2026-12-21 (b): recalls the register never captured.

Seven review agents read each regulator's own 2026 archive against the
register for the months it under-covers (January-March everywhere; the
months before late-starting sources came online: CAA Japan, MPI, the
Nordic agencies, NVWA, GIS and others). Each row here was read on the
regulator's own notice page, with the facts read kept in Notes ("Backfill
audit 2026-12-21 — read on the regulator's notice: ..."). Notices the audit
could not read on the regulator's page were not added.

1. A URL already sitting in Pending (gap-finder rows with headline
   Products) is re-set in place from the audited row and returned to
   'pending'.
2. Everything else is queued through tools/add_manual_row.py.
3. Every archive copy of an added URL is annotated SUPERSEDED.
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
ROWS_JSON = ROOT / "tools" / "rows_2026_12_21b.json"
TAG = "backfill audit 2026-12-21"
FIELDS = ("Date", "Source", "Company", "Brand", "Product", "Pathogen", "Reason",
          "Class", "Country", "Region", "Outbreak", "URL", "Notes")


def _k(u) -> str:
    return re.sub(r"^https?://(www\.)?", "", str(u or "").strip().rstrip("/").lower())


LITHIUM = "gocce%20di%20litio"


def _hold_lithium() -> None:
    """Serenity+ "Gocce di Litio" spray (Ministero della Salute, 2026-12-09)
    is back in Pending from main's own pipeline, with an Italian Reason and
    a firm ('Biomed S.r.l.') that the older archive copy names differently
    ('Biotrade Srl'). The ministry PDF is behind a security check from the
    review sandbox, so neither name can be confirmed. Held in Rejected for
    the operator instead of being promoted unverified."""
    import openpyxl
    from datetime import date
    wb = openpyxl.load_workbook(XLSX)
    pend, rej = wb["Pending"], wb["Rejected"]
    ph = [c.value for c in pend[1]]
    rh = [c.value for c in rej[1]]
    moved = 0
    for r in range(pend.max_row, 1, -1):
        if LITHIUM not in str(pend.cell(r, ph.index("URL") + 1).value or "").lower():
            continue
        row = {k: pend.cell(r, i + 1).value for i, k in enumerate(ph)}
        row["Status"] = "rejected"
        row["RejectedBy"] = "backfill audit 2026-12-21"
        row["RejectedAt"] = date.today().isoformat()
        row["RejectReason"] = ("[held 2026-12-21 — operator to confirm] Firm differs between "
                               "copies ('Biomed S.r.l.' here, 'Biotrade Srl' in the older "
                               "archive copy) and the ministry notice is not readable from "
                               "the review sandbox; not promoted unverified.")
        rej.append([row.get(k) for k in rh])
        pend.delete_rows(r)
        moved += 1
    wb.save(XLSX)
    wb.close()
    print(f"  lithium row(s) held in Rejected: {moved}")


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
    _hold_lithium()
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"BACKFILL rows={len(rows)} pending_reset={len(reset)} archive_superseded={sup}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
