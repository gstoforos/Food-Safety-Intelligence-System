# -*- coding: utf-8 -*-
"""Nightly operator 2026-12-29.

    python tools/nightly_operator_2026_12_29.py reject   # after the curator
    python tools/nightly_operator_2026_12_29.py finish   # after the promotion

The curator stamps verdicts and corrects fields but cannot move a row between
sheets. ``reject`` moves the six refused Pending rows to Weekly_Rejected with a
written reason. ``finish`` mirrors the curator's corrections into the
Weekly_Review copies and restores newest-first order in Recalls, which the
promote path (R.append) leaves broken. No row is deleted anywhere.
"""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-29"
BY = "nightly-operator 2026-12-29"
WEEK = "2027-01-03"

_NAFDAC = ("out_of_scope: {} is a medicine, not food. Rejected before for the "
           "same URL. nafdac.gov.ng is unreachable from this session, so this "
           "rests on the alert's own title in the URL and the earlier rejection.")
PENDING_OUT = {
    "rappel.conso.gouv.fr/fiche-rappel/24409/":
        "out_of_scope: labelling / hygiene-plan compliance. Fiche motif 'Défaut "
        "d'étiquetage avec indication des mentions réglementaires - Absence de "
        "PMS (Plan de Maîtrise Sanitaire)', risque 'Anomalie d'étiquetage'; no "
        "agent named (read 2026-12-29). Rejected before for the same reason.",
    "recallswiss.admin.ch/customer-access/#Recalls/1225":
        "duplicate: the same Barkat Cash & Carry / TRS cinnamon / lead recall is "
        "published in Recalls at https://www.blv.admin.ch/de/newnsb/Jkelbg0yBRXO.",
    "nafdac.gov.ng/public-alert-no-047-2026":
        _NAFDAC.format("Exforge / Tegretol CR tablets") +
        " The row's Company and Product (Auromedics ampicillin/sulbactam) do not "
        "match its own URL.",
    "nafdac.gov.ng/public-alert-no-050-2026":
        _NAFDAC.format("doxycycline 100 mg tablets"),
    "nafdac.gov.ng/public-alert-no-028-2026":
        _NAFDAC.format("children's ibuprofen oral suspension"),
    "nafdac.gov.ng/public-alert-no-044-2026":
        _NAFDAC.format("Pyrantrin (pyrantel pamoate) tablets") +
        " The row's Reason (glass particles in vial) does not match its own URL.",
}
MIRROR_FIELDS = ("Product", "Reason", "Notes", "LastUpdated")
MIRROR_KEYS = ("/fiche-rappel/24509/", "brenell-quality-frozen-dessert-products")


def _hdr(ws):
    return [str(c.value) if c.value is not None else "" for c in ws[1]]


def reject() -> None:
    wb = openpyxl.load_workbook(XLSX)
    ws, wr = wb["Pending"], wb["Weekly_Rejected"]
    h, hw = _hdr(ws), _hdr(wr)
    done = []
    for r in range(ws.max_row, 1, -1):
        src = {c: ws.cell(r, i + 1).value for i, c in enumerate(h) if c}
        hits = [k for k in PENDING_OUT
                if k.lower() in str(src.get("URL") or "").lower()]
        if len(hits) != 1:
            continue
        reason = PENDING_OUT[hits[0]]
        # A quoted live stamp in an archive is not a live defect, but keep the
        # rejected row's Notes verbatim: they are its audit trail.
        src.update({"Notes": f"[{BY}: REJECTED — {reason}] {src.get('Notes') or ''}".strip(),
                    "DateAdded": TODAY, "LastUpdated": TODAY, "Week_Added": WEEK,
                    "RejectedBy": BY, "RejectionReason": reason, "Reviewed": "Y"})
        wr.append([src.get(c) for c in hw])
        ws.delete_rows(r, 1)
        done.append(hits[0])
    if sorted(done) != sorted(PENDING_OUT):
        raise SystemExit(f"missing {set(PENDING_OUT) - set(done)} — nothing saved")
    wb.save(XLSX)
    print(f"Pending -> Weekly_Rejected: {len(done)}")


def finish() -> None:
    wb = openpyxl.load_workbook(XLSX)
    rec, wr = wb["Recalls"], wb["Weekly_Review"]
    h, hw = _hdr(rec), _hdr(wr)
    rows = [[c.value for c in row] for row in rec.iter_rows(min_row=2)]
    src = {r[h.index("URL")]: r for r in rows
           if any(k in str(r[h.index("URL")]) for k in MIRROR_KEYS)}
    n = 0
    for r in range(2, wr.max_row + 1):
        s = src.get(wr.cell(r, hw.index("URL") + 1).value)
        if s:
            n += 1
            for f in MIRROR_FIELDS:
                wr.cell(r, hw.index(f) + 1).value = s[h.index(f)]
    d = h.index("Date")
    ordered = sorted(rows, key=lambda r: str(r[d] or "")[:10], reverse=True)  # stable
    moved = 0
    for i, (old, new) in enumerate(zip(rows, ordered), start=2):
        if old is not new:
            moved += 1
            for j, v in enumerate(new, start=1):
                rec.cell(i, j).value = v
    wb.save(XLSX)
    print(f"Weekly_Review mirrored: {n}; Recalls positions re-sorted: {moved}")


if __name__ == "__main__":
    {"reject": reject, "finish": finish}[sys.argv[1]]()
