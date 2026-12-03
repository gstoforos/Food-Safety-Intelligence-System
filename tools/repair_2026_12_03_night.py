# -*- coding: utf-8 -*-
"""Nightly operator review 2026-12-03. Base: main at 681259a (22:12 Athens; replayed there after main moved mid-run).

Does only what the curator cannot; never deletes a row from the register
(rows MOVE from Pending/Recalls to Rejected with a written reason).

    python tools/repair_2026_12_03_night.py --phase reject         # Pending -> Rejected
    python tools/repair_2026_12_03_night.py --phase unpublish      # Recalls -> Rejected
    python tools/repair_2026_12_03_night.py --phase mirror         # Weekly_Review URL follows Recalls
    python tools/repair_2026_12_03_night.py --phase stamps         # stale cleanup stamps
    python tools/repair_2026_12_03_night.py --phase archive_notes  # stale "published copy wins" notes
    python tools/repair_2026_12_03_night.py --phase firmnames      # pipeline's own one-spelling rule
    python tools/repair_2026_12_03_night.py --phase sort           # Recalls newest-first
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-03"
BY = "nightly operator review 2026-12-03"
RC = "https://rappel.conso.gouv.fr/fiche-rappel/%s/interne"
NG = "https://nafdac.gov.ng/"
FSIS_PHA = ("https://www.fsis.usda.gov/recalls-alerts/"
            "fsis-issues-public-health-alert-meat-and-poultry-products-containing-biscuits")

PENDING_REJECTS = {
    NG + "public-alert-no-023-2026-alert-on-counterfeit-brands-of-proguanil-projeanil-and-re-granil-tablet-b-p-100mg-with-fake-nafdac-registration-number-04-6433-found-in-nigeria/":
        f"out of scope — {BY}: counterfeit MEDICINE (Proguanil tablets B.P. 100 mg), not a food. "
        "The Africa news gap-finder re-queued it at 18:44 UTC today; it has been archived on "
        "every earlier night for the same reason.",
    NG + "public-alert-no-039-2026-alert-on-the-risk-of-drug-poisoning-associated-with-concurrent-use-of-gabapentinoids-and-other-medicines/":
        f"out of scope — {BY}: medicines-safety alert (gabapentinoids), not a food. "
        "Re-queued by the Africa news gap-finder at 18:49 UTC today; the row has no Product.",
    "https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/green-lumber-holdings-llc-issues-recall-and-consumer-safety-alert":
        f"out of scope — {BY}: FDA classes this firm's product as a DRUG, not a food or a "
        "dietary supplement. openFDA drug enforcement, read by the operator on 2026-12-01: "
        "recall D-0304-2026, product_type 'Drugs', Class I, 'Green Lumber Natural Fuel For Men "
        "capsule', reason 'Marketed without an Approved NDA/ANDA: FDA analysis found this "
        "product to contain tadalafil'. The row has no Date and no hazard, and its Product and "
        "Reason are the page headline. Re-queued by the FDA HTML fallback at 02:11 UTC today.",
    "https://aesan.gob.es/en/alertas/2026_26":
        f"duplicate — {BY}: AESAN alert 2026_26, 'Ref ES2026/177', Listeria monocytogenes in "
        "Norwegian smoked salmon (Skandia / Gourmet / Carrefour, lot 361214), dated 01/04/2026 "
        "— read on the AESAN page by the operator on 2026-12-02. Published since 2026-03-31 at "
        "the same alert's older address (.../alertas_alimentarias/2026_26.htm). This is the "
        "English-path copy of an eight-month-old alert; the row has no Company and its Notes "
        "are the page furniture of a different alert (ES2025/648).",
    RC % 24244:
        f"out of scope — {BY}: labelling error, not a hazard finding. Fiche 24244 (ref "
        "2026-12-0017 version 1, 02/12/2026), read tonight: 'FILET DE SAUMON SOUS VIDE', sold by "
        "Supermarché Match Jarny; Motif 'ERREUR DE DLC (le produit a été étiqueté avec une DLC "
        "au 29/12/2026 au lieu du 04/12/202)'; Risques encourus 'Anomalie d'étiquetage'. No "
        "pathogen was found or named — the fiche says only that after the true date the product "
        "'peuvent présenter un risque microbiologique'. Labelling is outside the AFTS scope.",
    "https://www.blv.admin.ch/de/newnsb/XOtInOpS75hr":
        f"duplicate — {BY}: FSVO public warning 'Listerien in Rauchlachsprodukten, verkauft bei "
        "Manor' (03/12/2026). The same event is already published from the RecallSwiss entry "
        "#Recalls/1205, 'Manor ruft das Produkt «Schottisches Räucherlachs-Rückenfilet» aufgrund "
        "des Nachweises von Listerien zurück' (02/12/2026): same seller, same food, same "
        "organism, one day apart. This row has no Company and a German Product. blv.admin.ch is "
        "not reachable from this session, so the warning itself was not read: if it names "
        "smoked-salmon products beyond the back fillet, they belong on the published row's "
        "Product, not in a second row.",
    "https://data.food.gov.uk/food-alerts/id.html?_limit=100&_offset=0&_sort=-created&_sort=notation&_view=full":
        f"duplicate — {BY}: the URL is the FSA linked-data LISTING of all alerts, not a recall "
        "page. The row's own Notes name the alert: FSA-PRIN-50-2026, SuperValu and Centra salmon "
        "and prawn cocktail products, Listeria monocytogenes — published since October at "
        "https://alerts.food.gov.uk/news-alerts/alert/fsa-prin-50-2026 (2026-10-21). Same "
        "verdict as the URL agent's on this URL ('not an official recall page'). Re-queued by "
        "the Tavily gap-finder at 20:12 UTC.",
    "https://alerts.food.gov.uk/article/6841/Tesco-recalls-Tesco-Finest-Mozzarella-Pearls--Pesto-Orzo-Salad-because-of-possible-contamination-with-E.-coli-STEC":
        f"duplicate — {BY}: the FSA /article/<id>/<slug> address of FSA-PRIN-41-2026, published "
        "since 2026-08-25 at /news-alerts/alert/fsa-prin-41-2026 (Tesco Finest Mozzarella Pearls "
        "& Pesto Orzo Salad, STEC). Archived as 'duplicate_already_approved' before; that reason "
        "still holds. Re-queued by the Tavily gap-finder at 20:12 UTC with no Date. "
        "alerts.food.gov.uk returned HTTP 403 to this session.",
    "https://alerts.food.gov.uk/article/3176/OBrien-Fine-Foods-recalls-ham-products-because-of-possible-contamination-with-Listeria-monocytogenes":
        f"duplicate — {BY}: the FSA /article/<id>/<slug> address of FSA-PRIN-32-2026, published "
        "since 2026-07-01 at /news-alerts/alert/fsa-prin-32-2026 (O'Brien Fine Foods, Brady "
        "Family / Deluxe sliced ham, Listeria monocytogenes). Archived as "
        "'duplicate_already_approved' before; that reason still holds. Re-queued by the Tavily "
        "gap-finder at 20:12 UTC with no Date. alerts.food.gov.uk returned HTTP 403 to this "
        "session.",
    "https://www.aesan.gob.es/alertas/2025_55_Amp":
        f"stale — {BY}: AESAN alert 2025_55 (extension), 'Ref. ES2025/648', Listeria "
        "monocytogenes in a meat product from Spain — a 2025 alert, by its own number and "
        "reference. The row has no Date, no Company, and its Product is the page's navigation "
        "text ('arrow_back Volver atrás ...'). Queued by the Tavily gap-finder at 20:12 UTC. "
        "aesan.gob.es did not resolve from this session tonight; the verdict rests on the "
        "alert's own year in the URL and the reference captured in the row's Notes.",
}

UNPUBLISH = {
    RC % 24236:
        f"removed from Recalls — {BY}: duplicate of fiche 24247, published side by side as two "
        "identical Tier-1 rows (same Company, Product, Pathogen, Reason and Date). RappelConso "
        "issued this La Ferme de Charlin recall twice on 02/12/2026 — fiche 24236 (ref "
        "2026-12-0011) and fiche 24247 (ref 2026-12-0020). Both re-read tonight: same brand, "
        "same three product lines, 'Tous les lots', same sale period (01/10/2023 to 17/10/2026), "
        "same motif and risks. 24236 carries one identifier ('41049002', which is the "
        "processor's health mark, not a GTIN); 24247 carries the four GTINs, so 24247 is the "
        "copy that stays published. Same verdict as the 2026-12-02 operator review (PR #63, "
        "not merged), after which the hourly merge published both.",
    FSIS_PHA:
        f"removed from Recalls — {BY}: duplicate of the FSIS public health alert published "
        "since 2026-11-15 (row dated 2026-11-14, .../fsis-issues-public-health-alert-ready-eat-"
        "meat-products-containing-biscuits-recalled, Mmm! Meals Made In Minutes Biscuit & "
        "Sausage Gravy), and misdated. This row said 2026-12-01 / W49, but (1) its own Reason "
        "carries 'Recall ID PHA-11142026' — the alert of 14 November; (2) the pipeline's own "
        "capture of THIS url, archived in Weekly_Rejected on 2026-11-25, opens 'WASHINGTON, "
        "Nov. 14, 2026 – ... FSIS is issuing a public health alert for meat and poultry "
        "products containing FDA-regulated biscuits', so the page existed with a 14 November "
        "dateline a week before the date the row claims; (3) its states (AR, LA, MS, OK, TN, TX) "
        "are those of the 14 November alert. 2026-12-01 is the Food Safety News discovery date. "
        "Company 'Fresh & Ready Foods LLC' is supported by nothing captured from FSIS: that "
        "firm's sandwiches are FDA recalls, already published (2026-11-08 and 2026-11-18). One "
        "alert, one row: the 14 November row stands. fsis.usda.gov is not reachable from this "
        "session, so the page was not read; if FSIS did issue a NEW alert on 1 December, "
        "re-add it from the FSIS page with its own ID and date.",
    # Mirrors only: the morning fix of 2026-12-03 took these two rows out of
    # Recalls but left their Weekly_Review copies in the weekly mail queue.
    "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe/kontakte-faq":
        f"mirror of a row un-published by the morning fix 2026-12-03 — {BY}: the Recalls row "
        "(Parmentine 'Fried potatoes', URL = the AGES 'Kontakte & FAQ' page) was moved to "
        "Rejected this morning; this Weekly_Review copy was left behind.",
    "https://www.salute.gov.it/new/sites/default/files/external_data/avvisi_sicurezza_alimentare/REVOCADIRICHIAMO_1796052800.pdf":
        f"mirror of a row un-published by the morning fix 2026-12-03 — {BY}: the Recalls row "
        "(Poggino Salumi, the REVOCATION of a recall published as a Salmonella recall) was "
        "moved to Rejected this morning; this Weekly_Review copy was left behind.",
}

MIRROR_URL = {RC % 24215: RC % 24225}

# The Weekly_Rejected copy of the FSIS alert was stamped this morning
# "published copy wins". Tonight the published copy was removed as a duplicate.
ARCHIVE_NOTES = {
    FSIS_PHA:
        f"[{BY}: the published row on this URL was REMOVED tonight as a misdated duplicate of "
        "the 14 November FSIS alert already in Recalls (see its Rejected entry). Nothing on "
        "this URL is published any more; the 'published copy wins' note below is superseded.] ",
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
            if not note or str(a.cell(r, h.index("RejectedBy") + 1).value or "") == BY:
                continue
            cur = str(a.cell(r, col).value or "")
            if BY in cur:
                continue
            a.cell(r, col).value = note + cur
            n += 1
            print(f"  {name}:{r} annotated")
    print(f"ARCHIVE_NOTES={n}")


def firmnames(wb):
    """Run the pipeline's OWN spelling rule (pipeline/_firm_names.py) on Recalls.

    Main was red on tests/test_firm_names_are_uniform.py tonight: the hourly
    promote published RecallSwiss #1204 as 'ALDI SUISSE' beside the existing
    'Aldi Suisse' rows. merge_master applies this same function on every
    merge write; nothing here is the operator's judgment.
    """
    from pipeline._firm_names import unify_firm_names
    ws = wb["Recalls"]
    h = _head(ws)
    rows = [{k: ws.cell(r, i + 1).value for i, k in enumerate(h)
             if k in ("Source", "Company", "Brand")}
            for r in range(2, ws.max_row + 1)]
    before = [dict(r) for r in rows]
    unify_firm_names(rows)
    n = 0
    for r, (old, new) in enumerate(zip(before, rows), start=2):
        for k in ("Company", "Brand"):
            if old.get(k) != new.get(k):
                ws.cell(r, h.index(k) + 1).value = new[k]
                n += 1
                print(f"  Recalls:{r} {k}: {old[k]!r} -> {new[k]!r}")
    print(f"FIRM_NAMES={n}")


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
    want = {_key(RC % n) for n in (24225, 24256, 24235, 24246)}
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
                    choices=("reject", "unpublish", "mirror", "stamps", "sort", "archive_notes", "firmnames"))
    a = ap.parse_args()
    wb = openpyxl.load_workbook(XLSX)
    globals()[a.phase](wb)
    wb.save(XLSX)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
