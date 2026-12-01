# -*- coding: utf-8 -*-
"""Nightly operator review 2026-12-01. Base: main at 6f1bbfb (21:11 Athens).

Does only what the curator cannot; never deletes a row from the register
(rows MOVE from Pending/Recalls to Rejected with a written reason).

    python tools/repair_2026_12_01_night.py --phase reject     # Pending -> Rejected
    python tools/repair_2026_12_01_night.py --phase unpublish  # Recalls -> Rejected
    python tools/repair_2026_12_01_night.py --phase mirror     # Weekly_Review URL follows Recalls
    python tools/repair_2026_12_01_night.py --phase stamps     # stale cleanup stamps
    python tools/repair_2026_12_01_night.py --phase sort       # Recalls newest-first
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-01"
BY = "nightly operator review 2026-12-01"
RC = "https://rappel.conso.gouv.fr/fiche-rappel/%s/interne"
NG = "https://nafdac.gov.ng/"

PENDING_REJECTS = {
    NG + "public-alert-no-023-2026-alert-on-counterfeit-brands-of-proguanil-projeanil-and-re-granil-tablet-b-p-100mg-with-fake-nafdac-registration-number-04-6433-found-in-nigeria/":
        f"out of scope — {BY}: counterfeit MEDICINE (Proguanil tablets B.P. 100 mg), not a food. "
        "The news gap-finder re-queued it at 18:48 UTC today; it has been archived on every "
        "earlier night for the same reason.",
    NG + "public-alert-no-039-2026-alert-on-the-risk-of-drug-poisoning-associated-with-concurrent-use-of-gabapentinoids-and-other-medicines/":
        f"out of scope — {BY}: medicines-safety alert (gabapentinoids), not a food. "
        "Re-queued by the news gap-finder at 18:49 UTC today; the row has no Product.",
    "https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/green-lumber-holdings-llc-issues-recall-and-consumer-safety-alert":
        f"out of scope — {BY}: FDA classes this firm's product as a DRUG, not a food or a "
        "dietary supplement. openFDA drug enforcement (api.fda.gov/drug/enforcement.json, "
        "recalling_firm 'Green Lumber Holdings, LLC'), read tonight: recall D-0304-2026, "
        "product_type 'Drugs', Class I, 'Green Lumber Natural Fuel For Men capsule', reason "
        "'Marketed without an Approved NDA/ANDA: FDA analysis found this product to contain "
        "tadalafil'; the firm has no entry in the food enforcement endpoint (404, no match). "
        "The row itself has no Date and no hazard, and its Product and Reason are the page "
        "headline. fda.gov returned 401 to this session, so the press release was not read.",
}

UNPUBLISH = {
    "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe/kontakte-faq":
        f"removed from Recalls — {BY}: the URL is not a recall notice. It is the 'Kontakte & "
        "FAQ' page of the AGES product-warnings section; every other AGES row in the register "
        "(11 of them) cites a per-recall page under /produktwarnungen-produktrueckrufe/produkt/"
        "<slug> or an AGES news page. The row's facts came from a produktwarnung.eu headline "
        "('Rückruf: Glykoalkaloide in Parmentine festkochenden Speisekartoffeln via Kaufland'), "
        "which is about waxy table potatoes, not the 'Fried potatoes' the row published, and "
        "about Kaufland, which trades in Germany and has no stores in Austria — so 'AGES (AT)' "
        "/ Country Austria has no support in the row's own source. The German notice for this "
        "Parmentine recall is already published (BVL 261121_22_BW_Kartoffeln, dated "
        "2026-11-23), beside the EDEKA leg and four RappelConso fiches. The same headline was "
        "archived seven times before the 2026-12-01 catch-all 're-promotion allowed' exception "
        "published this copy. ages.at is not reachable from this session; the verdict rests on "
        "the URL's own path and the register, not on a page read.",
}

# Recalls URL changed through the curator tonight; the Weekly_Review mirror
# must not keep mailing a link that no longer serves the fiche.
MIRROR_URL = {RC % 24215: RC % 24225}


def _head(ws):
    return [c.value for c in ws[1]]


def _key(u):
    from pipeline.merge_master import _normalize_url_for_dedup
    return _normalize_url_for_dedup(str(u or "").strip())


def _archive_row(arch, src_head, vals, why):
    first = dict(zip(src_head, vals))
    out = []
    for h in _head(arch):
        if h in ("RejectReason", "RejectionReason"):
            out.append(why)
        elif h == "RejectedBy":
            out.append(BY)
        elif h in ("RejectedAt", "Week_Added"):
            out.append(TODAY)
        elif h == "Status":
            out.append("rejected")
        elif h == "Reviewed":
            out.append("Y")
        else:
            out.append(first.get(h, ""))
    arch.append(out)


def reject(wb):
    ws, arch = wb["Pending"], wb["Rejected"]
    head = _head(ws)
    iu, ipr = head.index("URL"), head.index("Product")
    keys = {_key(u): w for u, w in PENDING_REJECTS.items()}
    n = 0
    for r in range(ws.max_row, 1, -1):
        vals = [c.value for c in ws[r]]
        why = keys.get(_key(vals[iu])) if vals[iu] else None
        if why:
            _archive_row(arch, head, vals, why)
            ws.delete_rows(r, 1)
            n += 1
            print(f"  Pending:{r} -> Rejected: {str(vals[ipr])[:60]}")
    print(f"REJECTED={n}")


def unpublish(wb):
    ws, arch = wb["Recalls"], wb["Rejected"]
    head = _head(ws)
    iu = head.index("URL")
    n = 0
    for url, why in UNPUBLISH.items():
        for r in range(ws.max_row, 1, -1):
            vals = [c.value for c in ws[r]]
            if _key(vals[iu]) == _key(url):
                _archive_row(arch, head, vals, why)
                ws.delete_rows(r, 1)
                n += 1
                print(f"  Recalls:{r} -> Rejected: {url}")
    # The Weekly_Review mirror of an un-published row is ARCHIVED to
    # Weekly_Rejected with the same reason, not dropped: no row is deleted.
    wr, warch = wb["Weekly_Review"], wb["Weekly_Rejected"]
    wh = _head(wr)
    why_by_key = {_key(u): w for u, w in UNPUBLISH.items()}
    for r in range(wr.max_row, 1, -1):
        vals = [c.value for c in wr[r]]
        why = why_by_key.get(_key(vals[wh.index("URL")]))
        if why:
            _archive_row(warch, wh, vals, why)
            wr.delete_rows(r, 1)
            print(f"  Weekly_Review:{r} -> Weekly_Rejected (mirror row)")
    print(f"UNPUBLISHED={n}")


def mirror(wb):
    wr = wb["Weekly_Review"]
    wh = _head(wr)
    iu = wh.index("URL") + 1
    n = 0
    for r in range(2, wr.max_row + 1):
        for old, new in MIRROR_URL.items():
            if _key(wr.cell(r, iu).value) == _key(old):
                wr.cell(r, iu).value = new
                n += 1
                print(f"  Weekly_Review:{r} URL -> {new}")
    print(f"MIRRORED={n}")


def stamps(wb):
    """Drop the 'needs cleanup' stamps from the rows the curator translated tonight."""
    ws = wb["Recalls"]
    h = _head(ws)
    iu, inn = h.index("URL") + 1, h.index("Notes") + 1
    want = {_key(RC % n) for n in (24226, 24196, 24225, 24122)}
    n = 0
    for r in range(2, ws.max_row + 1):
        if _key(ws.cell(r, iu).value) not in want:
            continue
        cur = str(ws.cell(r, inn).value or "")
        new = cur
        for s in ("[needs cleanup: Product not in English]",
                  "[needs cleanup: Reason not in English]",
                  "[needs cleanup: Company/Brand not in English]"):
            new = new.replace(s, "")
        new = " ".join(new.split())
        if new != cur:
            ws.cell(r, inn).value = new
            n += 1
    print(f"STAMPS_CLEARED={n}")


def sort(wb):
    ws = wb["Recalls"]
    idate = _head(ws).index("Date")
    rows = [[c.value for c in row] for row in ws.iter_rows(min_row=2)]
    keyed = sorted(range(len(rows)),
                   key=lambda i: (str(rows[i][idate] or "")[:10], -i), reverse=True)
    if keyed == list(range(len(rows))):
        print("SORT: already newest-first")
        return
    for ri, i in enumerate(keyed, start=2):
        for ci, v in enumerate(rows[i], start=1):
            ws.cell(ri, ci).value = v
    print(f"SORT: {sum(1 for a, b in zip(keyed, range(len(rows))) if a != b)} rows moved")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", required=True,
                    choices=("reject", "unpublish", "mirror", "stamps", "sort"))
    a = ap.parse_args()
    wb = openpyxl.load_workbook(XLSX)
    globals()[a.phase](wb)
    wb.save(XLSX)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
