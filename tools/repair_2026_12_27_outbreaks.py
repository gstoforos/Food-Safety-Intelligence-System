# -*- coding: utf-8 -*-
"""Weekly outbreak verification 2026-12-27 — two alerts published twice.

Scope: Recalls rows dated 2026-11-12 .. 2026-12-27 (last 45 days) plus all of
November 2026 (the most recently closed month): 639 rows dated 2026-11-01 ..
2026-12-25. Outbreak=1 rows in scope before and after this script: 0.
November 2026 was published (rebuilt 2026-12-21) with 333 recalls and 0
outbreaks; this script takes the register's November count 333 -> 332
(row 1 below) and leaves the outbreak count at 0.

OUTBREAK FLAGS: nothing flipped. Every Outbreak=0 candidate whose Reason,
Notes or Product names cases/illness/outbreak was checked; none has an
authority page read today that states illnesses linked to the product.
Two RASFF rows whose own RASFF subject names a human case / an outbreak
could not be read (RASFF Window is a JavaScript shell and its backend
refuses automated reads); they are noted, not flipped (decision for George):
  * RASFF 892654 (2026.11089, 2026-12-14): "Foodborne outbreak presumably
    caused by histamine in salmon cubes from Poland".
  * RASFF 888825 (2026-11-26): "Listeria monocytogenes in anchovy fillets in
    oil from Morocco detected following an investigation for a human case of
    listeriosis".

DUPLICATES (Step 4 — same Source, same firm, same hazard, two URLs):
1. BLV (CH), 2026-11-13, Aldi Suisse AG, Listeria monocytogenes, mini
   chicken breast fillet pieces. Published as the FSVO RecallSwiss recall
   record (Recalls/1191, captured FSVO title "Aldi Suisse AG ruft das
   Produkt «Mini-Hähnchenbrust-Filetstücke» in den Sorten «Mini Klassik,
   Mini Paprika und Mini Curry» wegen Nachweis auf Listerien zurück") AND as
   the FSVO public warning blv.admin.ch/de/newnsb/BRX4VP3-xxIP ("Öffentliche
   Warnung: Listerien in Mini-Hähnchenbrust-Filetstücken 150g, verkauft bei
   ALDI SUISSE AG", 13 November 2026, varieties Mini-Classic, Mini-Curry,
   Mini-Paprika, best-before 14.11 / 17.11 / 20.11 / 24.11 / 30.11.2026;
   "hat die Produkte umgehend aus dem Verkauf genommen und einen Rückruf
   gestartet"; no illness stated). One recall, one regulator, two URLs. The
   RecallSwiss copy stays: it is the form every BLV recall row cites and the
   one the November report page cites; the warning copy goes.
2. CFIA, 2026-12-23, Le Fromage au Village Inc. licence cancellation
   (#9DM4P9DP), published in English (inspection.canada.ca/en/.../
   fromage-au-village-inc-1) AND in French (.../fr/.../permis/
   fromage-au-village-inc-1). Both read 2026-12-27: same action, same
   licence, effective 18 December 2026; no illness stated. The English copy
   stays; whether a licence cancellation belongs in Recalls at all is left
   to George.

Archives are append-only: one Rejected row per removal. The same URLs are
dropped from Weekly_Review (the Sunday review list, not an archive).
Idempotent: a second run changes nothing and never fails because a row
already moved.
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
TODAY = "2026-12-27"
BY = "outbreak check " + TODAY
TAG = "[outbreak check 2026-12-27"

ALDI_KEEP = "https://www.recallswiss.admin.ch/customer-access/#Recalls/1191"
ALDI_DUP = "https://www.blv.admin.ch/de/newnsb/BRX4VP3-xxIP"
CFIA_KEEP = ("https://inspection.canada.ca/en/inspection-and-enforcement/"
             "actions-taken/licences/fromage-au-village-inc-1")
CFIA_DUP = ("https://inspection.canada.ca/fr/inspection-application/"
            "mesures-prises/permis/fromage-au-village-inc-1")
RASFF_HISTAMINE = "https://webgate.ec.europa.eu/rasff-window/screen/notification/892654"
RASFF_ANCHOVY = "https://webgate.ec.europa.eu/rasff-window/screen/notification/888825"

WHY_ALDI = (
    "duplicate_of_published_recall — the FSVO public warning (blv.admin.ch "
    "newnsb BRX4VP3-xxIP, 13 November 2026, \"Öffentliche Warnung: Listerien "
    "in Mini-Hähnchenbrust-Filetstücken 150g, verkauft bei ALDI SUISSE AG\") "
    "of the Aldi Suisse recall PUBLISHED under the FSVO RecallSwiss record "
    "Recalls/1191 (same date, same firm, same product and varieties, same "
    "hazard; the warning says ALDI \"einen Rückruf gestartet\"). One recall, "
    "one regulator, two URLs. Read 2026-12-27; no illness stated. Never "
    "re-promote.")
WHY_CFIA = (
    "duplicate_of_published_recall — the French-language copy of the CFIA "
    "licence cancellation published in English at " + CFIA_KEEP + " (same "
    "action: Safe Food for Canadians licence no. 9DM4P9DP of Le Fromage au "
    "Village Inc. revoked effective 18 December 2026, notice dated 23 "
    "December 2026). Both pages read 2026-12-27; no illness stated. One "
    "regulator action, two language URLs. Never re-promote.")

NOTE_ALDI = (
    TAG + ": the copy kept for this recall; the FSVO public-warning copy "
    + ALDI_DUP + " was removed as its duplicate. Read on that warning "
    "page: varieties Mini-Classic, Mini-Curry, Mini-Paprika, 150 g, "
    "best-before 14.11.2026, 17.11.2026, 20.11.2026, 24.11.2026, "
    "30.11.2026, sold at all ALDI SUISSE stores; no illness stated, "
    "Outbreak 0.]")
NOTE_CFIA = (
    TAG + ": read today — a licence cancellation (effective 18 December "
    "2026; grounds: false or misleading information; licence suspended "
    "since 22 October 2026 over Listeria controls and traceability), not "
    "a recall notice; no illness stated, Outbreak 0. The French copy was "
    "removed as its duplicate. Whether this enforcement row belongs in "
    "Recalls is left to George.]")
NOTE_HIST = (
    TAG + ": UNVERIFIABLE — the RASFF subject on this row says \"Foodborne "
    "outbreak presumably caused by histamine\", but the RASFF Window page "
    "and its backend refused automated reads today and no second authority "
    "source was found. Outbreak left 0 (never flipped on an unread page); "
    "decision for George.]")
NOTE_ANCH = (
    TAG + ": UNVERIFIABLE — the RASFF subject on this row says the Listeria "
    "was \"detected following an investigation for a human case of "
    "listeriosis\" (one case; no strain match stated in the subject). The "
    "RASFF page refused automated reads today. Outbreak left 0 (never "
    "flipped on an unread page); decision for George.]")


def _head(ws):
    return [c.value for c in ws[1]]


def _key(u):
    from pipeline.merge_master import _normalize_url_for_dedup
    return _normalize_url_for_dedup(str(u or "").strip())


def _find(ws, url):
    head = _head(ws)
    iu = head.index("URL") + 1
    t = _key(url)
    return [r for r in range(2, ws.max_row + 1) if _key(ws.cell(r, iu).value) == t]


def _archive(arch, row, reason):
    out = []
    for h in _head(arch):
        if h in ("RejectReason", "RejectionReason"):
            out.append(reason)
        elif h == "RejectedBy":
            out.append(BY)
        elif h == "RejectedAt":
            out.append(TODAY)
        elif h == "Status":
            out.append("rejected")
        else:
            out.append(row.get(h, ""))
    arch.append(out)


def _remove(ws, arch, wr, keep, dup, why):
    """Move every Recalls copy of dup to Rejected, only if keep is published."""
    removed = wr_changed = 0
    if not _find(ws, keep):
        print(f"  Recalls: {keep} is not published — {dup} left in place")
        return 0, 0
    head = _head(ws)
    iby = _head(arch).index("RejectedBy") + 1
    for r in sorted(_find(ws, dup), reverse=True):
        row = {h: ws.cell(r, i + 1).value for i, h in enumerate(head)}
        if not any(str(arch.cell(a, iby).value or "") == BY for a in _find(arch, dup)):
            _archive(arch, row, "Removed from Recalls by the " + BY + " — " + why)
        ws.delete_rows(r, 1)
        removed += 1
        print(f"  Recalls: REMOVED row {r} {dup}")
    for r in sorted(_find(wr, dup), reverse=True):
        wr.delete_rows(r, 1)
        wr_changed += 1
        print(f"  Weekly_Review: dropped {dup}")
    return removed, wr_changed


def _note(ws, url, note):
    inn = _head(ws).index("Notes") + 1
    n = 0
    for r in _find(ws, url):
        notes = str(ws.cell(r, inn).value or "")
        if TAG not in notes:
            ws.cell(r, inn).value = (notes + " " + note).strip()
            n += 1
            print(f"  Recalls: noted row {r} {url}")
    return n


def main() -> int:
    wb = openpyxl.load_workbook(XLSX)
    ws, arch, wr = wb["Recalls"], wb["Rejected"], wb["Weekly_Review"]
    removed = changed = wr_changed = 0

    for keep, dup, why in ((ALDI_KEEP, ALDI_DUP, WHY_ALDI),
                           (CFIA_KEEP, CFIA_DUP, WHY_CFIA)):
        a, b = _remove(ws, arch, wr, keep, dup, why)
        removed += a
        wr_changed += b

    for url, note in ((ALDI_KEEP, NOTE_ALDI), (CFIA_KEEP, NOTE_CFIA),
                      (RASFF_HISTAMINE, NOTE_HIST), (RASFF_ANCHOVY, NOTE_ANCH)):
        changed += _note(ws, url, note)

    if removed or changed or wr_changed:
        wb.save(XLSX)
    wb.close()
    if removed or changed:
        from pipeline.merge_master import mirror_json_from_xlsx
        print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"ROWS_REMOVED={removed} ROWS_CHANGED={changed} "
          f"WEEKLY_REVIEW_CHANGED={wr_changed}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
