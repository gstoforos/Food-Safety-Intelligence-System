"""Operator rulings 2026-12-28 (c):

* Abbott therapeutic nutrition (FDA, 2026-12-26), 52 lots in 8 fl oz cartons,
  potential spoilage: in scope as loss of commercial sterility ("it's
  aseptic spoilage; if food, yes"). Re-queued from Weekly_Rejected.
* CAA (JP) 00000036368 Saga-n kimchi, visible yeast growth: in scope.
* Ministero della Salute sardines row ("check"): the ministry PDF cannot be
  read here (bot screen), but its file name carries lots 26491-26494 and
  three independent reports of the same notice (il Fatto Alimentare, Open,
  notizie.it) give the product as "sarde alla veneziana" by Cucina Nostrana
  Srl Unipersonale, Maerne di Martellago (VE), mark 2340 UE IT, 250 g trays,
  histamine over the limit in sardines from Croatia (RASFF 891520, already
  published). The row stays published; its Product said "Sardines in
  tomato sauce", which is wrong — corrected here.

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
ROWS_JSON = ROOT / "tools" / "rows_2026_12_28c.json"
TAG = "operator ruling 2026-12-28"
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
    print(f"RULINGS-28 rows={len(rows)} pending_reset={len(reset)} archive_superseded={sup}")
    _fix_sardines()
    return 0


SARDINES_URL = "Richiamo%2026491_26492_26493_26494%20Sarde%20veneziana"
SARDINES_PRODUCT = ("Sarde alla veneziana (Venetian-style sardines with "
                    "sweet-and-sour onions), 250 g trays, lots 26491, 26492, "
                    "26493 and 26494")
SARDINES_NOTE = (" [operator check 2026-12-28: the ministry PDF is behind a "
                 "bot screen here; its file name carries lots 26491-26494, and "
                 "il Fatto Alimentare, Open and notizie.it report the same "
                 "notice: sarde alla veneziana by Cucina Nostrana Srl "
                 "Unipersonale, via Sergio Toniolo 3, Maerne di Martellago (VE), "
                 "mark 2340 UE IT, 250 g trays, histamine over the limit in "
                 "sardines from Croatia (RASFF 891520). Product corrected from "
                 "'Sardines in tomato sauce']")


def _fix_sardines() -> None:
    import openpyxl
    wb = openpyxl.load_workbook(XLSX)
    n = 0
    for name in ("Recalls", "Weekly_Review", "Pending"):
        ws = wb[name]
        h = [c.value for c in ws[1]]
        iu, ip, inn = (h.index(c) + 1 for c in ("URL", "Product", "Notes"))
        for r in range(2, ws.max_row + 1):
            if SARDINES_URL in str(ws.cell(r, iu).value or ""):
                ws.cell(r, ip).value = SARDINES_PRODUCT
                cur = str(ws.cell(r, inn).value or "")
                if "operator check 2026-12-28" not in cur:
                    ws.cell(r, inn).value = (cur + SARDINES_NOTE)[:3000]
                n += 1
                print(f"  {name}:{r}: sardines Product corrected")
    wb.save(XLSX)
    wb.close()
    from pipeline.merge_master import mirror_json_from_xlsx
    mirror_json_from_xlsx(XLSX, JSON)
    print(f"SARDINES fixed={n}")


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
