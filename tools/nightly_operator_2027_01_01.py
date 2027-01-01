# -*- coding: utf-8 -*-
"""Nightly operator 2027-01-01. Run once, after the curator.

The curator corrects fields but cannot move a row between sheets or reach
Weekly_Review. This moves seven Pending rows to Weekly_Rejected with a written
reason and copies the curator's corrections into the Weekly_Review copies.
No row is dropped from the workbook.
"""
from __future__ import annotations

from pathlib import Path

import openpyxl

XLSX = Path(__file__).resolve().parents[1] / "docs" / "data" / "recalls.xlsx"
TODAY = "2027-01-01"
BY = "nightly-operator 2027-01-01"
WEEK = "2027-01-03"

_NAFDAC = ("out_of_scope: {} is a medicine, not food. Rejected before for the "
           "same URL. nafdac.gov.ng is unreachable from this session, so this "
           "rests on the alert's own title in the URL and the earlier rejection.")
PENDING_OUT = {
    "gasco-industrial-corp-issues-voluntary-recall":
        "out_of_scope: ethyl alcohol 70% first aid antiseptic and sanitizing "
        "spray (methanol), not food (FDA page read 2027-01-01).",
    "nafdac.gov.ng/public-alert-no-028-2026":
        _NAFDAC.format("children's ibuprofen oral suspension"),
    "nafdac.gov.ng/public-alert-no-045-2026":
        _NAFDAC.format("a counterfeit Roche oncology product"),
    "fsai.ie/news-and-alerts/food-alerts/recall-of-el-avion-pink-pepper":
        "duplicate: FSAI alert 2026.74 (EL AVION Pink Pepper, batches 7426 and "
        "151026) is already published in Recalls under the same page. "
        "SUPERSEDED by that published row.",
    "alerts.food.gov.uk/article/6816/":
        "duplicate: second address of FSA-PRIN-38-2026 (Greencore, Listeria), "
        "already published in Recalls dated 2026-08-07.",
    "alerts.food.gov.uk/article/3133/":
        "duplicate: second address of FSA-PRIN-29-2026 (Prepworld, Salmonella), "
        "already published in Recalls dated 2026-06-23.",
    "food.gov.uk/news-alerts/alert/fsa-prin-41-2025":
        "out_of_period: FSA-PRIN-41-2025 (La Sovrana, C. botulinum) was created "
        "2025-08-28 per data.food.gov.uk; the register starts 2026-01. "
        "Rejected before for the same URL.",
}
MIRROR_FIELDS = ("Product", "Reason", "Notes", "LastUpdated")
MIRROR_KEYS = ("/fiche-rappel/24540/", "/fiche-rappel/24537/",
               "robert-giacomini-dairy-inc-dba-point-reyes")


def _hdr(ws):
    return [str(c.value) if c.value is not None else "" for c in ws[1]]


def main() -> None:
    wb = openpyxl.load_workbook(XLSX)
    ws, wrej = wb["Pending"], wb["Weekly_Rejected"]
    h, hw = _hdr(ws), _hdr(wrej)
    done = []
    for r in range(ws.max_row, 1, -1):
        src = {c: ws.cell(r, i + 1).value for i, c in enumerate(h) if c}
        hits = [k for k in PENDING_OUT if k in str(src.get("URL") or "").lower()]
        if len(hits) != 1:
            continue
        reason = PENDING_OUT[hits[0]]
        src.update({
            "Notes": f"[{BY}: REJECTED — {reason}] {src.get('Notes') or ''}".strip(),
            "DateAdded": TODAY, "LastUpdated": TODAY, "Week_Added": WEEK,
            "RejectedBy": BY, "RejectionReason": reason, "Reviewed": "Y"})
        wrej.append([src.get(c) for c in hw])
        ws.delete_rows(r, 1)
        done.append(hits[0])
    if sorted(done) != sorted(PENDING_OUT):
        raise SystemExit(f"missing {set(PENDING_OUT) - set(done)} — nothing saved")

    rec, rev = wb["Recalls"], wb["Weekly_Review"]
    h, hw = _hdr(rec), _hdr(rev)
    u = h.index("URL")
    src = {row[u]: row for row in rec.iter_rows(min_row=2, values_only=True)
           if any(k in str(row[u]) for k in MIRROR_KEYS)}
    n = 0
    for r in range(2, rev.max_row + 1):
        s = src.get(rev.cell(r, hw.index("URL") + 1).value)
        if s:
            n += 1
            for f in MIRROR_FIELDS:
                rev.cell(r, hw.index(f) + 1).value = s[h.index(f)]
    if n != len(MIRROR_KEYS):
        raise SystemExit(f"mirrored {n} of {len(MIRROR_KEYS)} — nothing saved")
    wb.save(XLSX)
    print(f"Pending -> Weekly_Rejected: {len(done)}; Weekly_Review mirrored: {n}")


if __name__ == "__main__":
    main()
