# -*- coding: utf-8 -*-
"""Nightly operator review 2026-12-02. Base: main at fe6be04 (21:11 Athens).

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
TODAY = "2026-12-02"
BY = "nightly operator review 2026-12-02"
RC = "https://rappel.conso.gouv.fr/fiche-rappel/%s/interne"
NG = "https://nafdac.gov.ng/"

PENDING_REJECTS = {
    NG + "public-alert-no-023-2026-alert-on-counterfeit-brands-of-proguanil-projeanil-and-re-granil-tablet-b-p-100mg-with-fake-nafdac-registration-number-04-6433-found-in-nigeria/":
        f"out of scope — {BY}: counterfeit MEDICINE (Proguanil tablets B.P. 100 mg), not a food. "
        "The Africa news gap-finder re-queued it at 18:50 UTC today; it has been archived on "
        "every earlier night for the same reason.",
    NG + "public-alert-no-039-2026-alert-on-the-risk-of-drug-poisoning-associated-with-concurrent-use-of-gabapentinoids-and-other-medicines/":
        f"out of scope — {BY}: medicines-safety alert (gabapentinoids), not a food. "
        "Re-queued by the Africa news gap-finder at 18:49 UTC today; the row has no Product.",
    "https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/green-lumber-holdings-llc-issues-recall-and-consumer-safety-alert":
        f"out of scope — {BY}: FDA classes this firm's product as a DRUG, not a food or a "
        "dietary supplement. openFDA drug enforcement, read by the operator on 2026-12-01: "
        "recall D-0304-2026, product_type 'Drugs', Class I, 'Green Lumber Natural Fuel For Men "
        "capsule', reason 'Marketed without an Approved NDA/ANDA: FDA analysis found this "
        "product to contain tadalafil'; the firm has no entry in the food enforcement endpoint. "
        "The row has no Date and no hazard, and its Product and Reason are the page headline. "
        "Re-queued by the FDA HTML fallback at 02:11 UTC today.",
    "https://aesan.gob.es/en/alertas/2026_26":
        f"duplicate — {BY}: AESAN alert 2026_26, 'Ref ES2026/177', Listeria monocytogenes in "
        "Norwegian smoked salmon (Skandia / Gourmet / Carrefour, lot 361214), dated 01/04/2026 "
        "— read on the AESAN page tonight. It has been published since 2026-03-31 at the same "
        "alert's older address (.../alertas_alimentarias/2026_26.htm), with its extension at "
        "2026_27.htm. This is the English-path copy of an eight-month-old alert; the row has no "
        "Company and its Notes are the page furniture of a different alert (ES2025/648). "
        "Queued by the Tavily gap-finder on 2026-12-01.",
    "https://www.salute.gov.it/new/it/tema/valutazione-e-comunicazione-del-rischio-alimentare/":
        f"not a recall — {BY}: the URL is the Ministry's topic page 'Valutazione e "
        "comunicazione del rischio alimentare', and the row's own text is a guidance note on "
        "Regulation (EU) 2024/2895 (Listeria monocytogenes criteria for ready-to-eat foods). No "
        "product, no firm, no lot, no date: Company and Brand are the regulator's name and "
        "Product is the truncated page title. Queued by the DDGS gap-finder at 00:11 UTC today. "
        "salute.gov.it is not reachable from this session; the verdict rests on the URL path "
        "and the row's own snippet.",
    RC % 24236:
        f"duplicate — {BY}: RappelConso published this La Ferme de Charlin recall twice on "
        "02/12/2026 — fiche 24236 (ref 2026-12-0011) and fiche 24247 (ref 2026-12-0020). Both "
        "were read tonight: same brand, same three product lines, 'Tous les lots', same sale "
        "period (01/10/2023 to 17/10/2026), same motif and risk. 24236 carries one GTIN "
        "(41049002) and one date; 24247 carries the four GTINs and their dates, so 24247 is the "
        "copy that is published and this one is archived as its duplicate (same company + "
        "product + date).",
}

UNPUBLISH = {
    "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe/kontakte-faq":
        f"removed from Recalls — {BY} (same verdict as the 2026-12-01 operator review, whose "
        "PR #62 was not merged, so the row was still published): the URL is not a recall "
        "notice. It is the 'Kontakte & FAQ' page of the AGES product-warnings section; every "
        "other AGES row in the register cites a per-recall page under "
        "/produktwarnungen-produktrueckrufe/produkt/<slug> or an AGES news page. The row's "
        "facts came from a produktwarnung.eu headline ('Rückruf: Glykoalkaloide in Parmentine "
        "festkochenden Speisekartoffeln via Kaufland'), which is about waxy table potatoes, not "
        "the 'Fried potatoes' the row published, and about Kaufland, which has no stores in "
        "Austria — so 'AGES (AT)' / Country Austria has no support in the row's own source. The "
        "German notice for this Parmentine recall is already published (BVL "
        "261121_22_BW_Kartoffeln). ages.at is not reachable from this session; the verdict "
        "rests on the URL's own path and the register, not on a page read.",
    "https://www.salute.gov.it/new/sites/default/files/external_data/avvisi_sicurezza_alimentare/REVOCADIRICHIAMO_1796052800.pdf":
        f"removed from Recalls — {BY}: this is the REVOCATION of a recall, published as a "
        "recall. The document is 'REVOCADIRICHIAMO' (revoca di richiamo) and the row's own "
        "Reason says so: 'Revoked recall after official sampling by the competent authority "
        "with favorable result: Salmonella absent in all sampled units'. The row published "
        "Pathogen 'Salmonella absent', Tier 1 — a Salmonella recall of Poggino Salumi cured "
        "sausage on the strength of a notice that says the product is clear. A withdrawn recall "
        "is not a hazard event; the register holds no row for the original Poggino recall that "
        "this notice withdraws. Discovered via ilfattoalimentare.it and published by the "
        "confirm agent on 2026-12-02. salute.gov.it is not reachable from this session; the "
        "verdict rests on the document's own name and the row's own Reason.",
}

# Recalls URL changed through the curator tonight; the Weekly_Review mirror
# must not keep mailing a link that no longer serves the fiche.
MIRROR_URL = {RC % 24215: RC % 24225}


# A URL that is both published and archived must say which copy wins
# (tests/test_a_recall_is_not_both_published_and_rejected.py). Main was red on
# these two tonight; the third offender shared the AGES 'Kontakte & FAQ' URL
# and went away when that row was un-published.
ARCHIVE_NOTES = {
    "https://www.gov.pl/web/gis/ostrzezenie-publiczne-dotyczace-zywnosci-stwierdzenie-przekroczenia-najwyzszego-dopuszczalnego-poziomu-ochratoksyny-a-w-mielonej-kawie":
        f"[duplicate — {BY}: this notice has been published since 2026-11-19 (Bialetti "
        "Industrie SpA ground coffee, ochratoxin A, lots LC5 BD160B / BD161B / BD149T). The "
        "Polish gap-finder re-found it through natemat.pl on 2026-12-02, its extractor timed "
        "out, and it archived a title-only copy. That is not a content verdict; the published "
        "row is the copy that stands.] ",
    "https://www.fsis.usda.gov/recalls-alerts/fsis-issues-public-health-alert-meat-and-poultry-products-containing-biscuits":
        f"[unresolved contradiction — {BY}: this URL was PUBLISHED on 2026-12-02 by the "
        "'re-promotion allowed' exception while this archive copy stood. The notice is real "
        "(this copy's own captured text opens 'WASHINGTON, Nov. 14, 2026 – ... FSIS is issuing "
        "a public health alert for meat and poultry products containing FDA-regulated "
        "biscuits'), but the published row is dated 2026-12-01, not 2026-11-14, and names "
        "Fresh & Ready Foods LLC as Company, which nothing captured from FSIS supports. "
        "fsis.usda.gov is not reachable from the operator session and the curator refused the "
        "Date correction for that reason (proposal 20261202T204500Z). A human reads the FSIS "
        "page, then either corrects Date and Company on the published row and marks this copy "
        "SUPERSEDED, or un-publishes it.] ",
}


def archive_notes(wb):
    n = 0
    for name in ("Weekly_Rejected", "Rejected"):
        a = wb[name]
        h = _head(a)
        col = next(h.index(c) + 1 for c in ("RejectionReason", "RejectReason") if c in h)
        keys = {_key(u): w for u, w in ARCHIVE_NOTES.items()}
        for r in range(2, a.max_row + 1):
            note = keys.get(_key(a.cell(r, h.index("URL") + 1).value))
            if not note:
                continue
            cur = str(a.cell(r, col).value or "")
            if BY in cur:
                continue
            a.cell(r, col).value = note + cur
            n += 1
            print(f"  {name}:{r} annotated")
    print(f"ARCHIVE_NOTES={n}")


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
    want = {_key(RC % n) for n in (24226, 24196, 24225, 24122, 24247)}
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
                    choices=("reject", "unpublish", "mirror", "stamps", "sort", "archive_notes"))
    a = ap.parse_args()
    wb = openpyxl.load_workbook(XLSX)
    globals()[a.phase](wb)
    wb.save(XLSX)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
