"""Operator rulings 2026-12-27 (c), each applied to the rows it names:

1. Rejected Status values no code reads: "Rejected" (84 rows, gap-finder
   rules of August) -> "rejected"; a date written into Status (2 rows,
   2026-08-13) -> "rejected" with the date moved to RejectedAt when that is
   empty; "pending*" statuses left on archived rows (11, operator review of
   2026-08-28) -> "rejected". Empty Status (the historical default) and
   SUPERSEDED / DUPLICATE are left as they are.
2. Pending: the FDA "Ready Pac Foods" row is a 2026 news headline carrying
   FDA's page for the February 8, 2024 Ready Pac recall — stale, archived.
3. Recalls, removed and archived (out of scope or no authority URL):
   - Biomed S.r.l. "SERENITY+" lithium spray (Ministero della Salute,
     2026-12-09): lithium in a supplement is not in AFTS scope (ruling).
   - CFIA licence cancellation of Le Fromage au Village Inc., English and
     French pages (2026-12-23): an enforcement action on a firm, not a
     product recall — and two rows for one action.
   - CFIA RA-83051 dated 2026-12-10: the 2026-12-10 product update of the
     recall already published as 2026-12-05 (same RA number). The 12-05 row
     keeps CFIA's original published date and is widened to all three
     brands; CFIA's own page: original published 2026-12-05, updates
     2026-12-10 (products) and 2026-12-24 (distribution).
   - EFET (GR) Milbona HIGH PROTEIN pudding (June 2026): EFET recalled it for
     altered organoleptic characteristics (colour, texture, odor) — a
     quality defect, no hazard named.
   - MFDS (KR) edible-ice survey, two rows: a sampling survey of
     food-service ice, not a recall of a product.
   - Five rows whose regulator page could not be found after a search on
     2026-12-27 (each cites a news site): BVL Green Box enoki, BVL REWE
     Dortmund Mettwurst, VFA HiPP carrot-potato jar, Ministero della Salute
     La Vecje salame, COFEPRIS Alula Gold. Archived so they return if the
     authority page is found.
   Also: the nine RappelConso livestock-feed copies a stale row-merge put
   back into Weekly_Review (pipeline/xlsx_merge fixed in the same change).
4. Recalls, URL repaired to the regulator's own page (read 2026-12-27):
   - ANMAT (AR) Nestlé: argentina.gob.ar "Retiro del Mercado – NESTLÉ
     ARGENTINA S.A.", published 05 de enero de 2026.
   - COMESA: the COMESA Competition and Consumer Commission's own warning
     notice CCC/CP/CA/03/2026, dated 23 March 2026.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"
TAG = "operator ruling 2026-12-27"
TODAY = "2026-12-27"

OUT_OF_SCOPE = "out of scope ({tag}): {why}"
NO_URL = ("no authority URL ({tag}): the row cites a news site and the "
          "regulator's own notice could not be found on a search of "
          "2026-12-27; archived so it can return when the notice is found")

REMOVE = [
    # (url fragment, company fragment or None, reason)
    ("Gocce%20di%20Litio%20spray", "Biomed",
     OUT_OF_SCOPE.format(tag=TAG, why="lithium in a food supplement is an "
                         "unauthorized ingredient, not a contaminant; the "
                         "operator ruled it not in AFTS scope")),
    ("inspection.canada.ca/en/inspection-and-enforcement/actions-taken/"
     "licences/fromage-au-village-inc-1", None,
     OUT_OF_SCOPE.format(tag=TAG, why="CFIA licence cancellation — an "
                         "enforcement action on a firm, not a product "
                         "recall (the recall itself is RA-83051)")),
    ("inspection.canada.ca/fr/inspection-application/mesures-prises/"
     "permis/fromage-au-village-inc-1", None,
     OUT_OF_SCOPE.format(tag=TAG, why="CFIA licence cancellation, French "
                         "page of the same action — not a product recall")),
    ("fromagerie-taiga-brand-cheese-0", None,
     "DUPLICATE (%s): CFIA RA-83051 is already published as 2026-12-05, "
     "CFIA's original published date; this row is its 2026-12-10 update "
     "(additional products), now folded into that row" % TAG),
    ("efet.gr/index.php/el/enimerosi/deltia-typou", "Fude+Serrahm",
     OUT_OF_SCOPE.format(tag=TAG, why="EFET recalled the batch for altered "
                         "organoleptic characteristics (colour, texture, "
                         "odor) — a quality defect, no hazard named")),
    ("en.sedaily.com/society/2026/03/26/bacteria-found-in-ice", None,
     OUT_OF_SCOPE.format(tag=TAG, why="a sampling survey of food-service "
                         "ice, not a recall of a product")),
    ("en.sedaily.com/NewsView/2REI1NCM2Q", None,
     OUT_OF_SCOPE.format(tag=TAG, why="a sampling survey of food-service "
                         "ice, not a recall of a product (second row of the "
                         "same survey)")),
    ("produktwarnung.eu/2026/04/23/rueckruf-listerien-in-enoki", None,
     NO_URL.format(tag=TAG)),
    ("produktwarnung.eu/2026/04/23/rueckruf-ecoli-rewe-dortmund", None,
     NO_URL.format(tag=TAG)),
    ("vietnam.vnanet.vn/english/tin-van/vietnam-warns-of-hipp", None,
     NO_URL.format(tag=TAG)),
    ("ilfattoalimentare.it/richiamo-salame-nostrano-2.html", None,
     NO_URL.format(tag=TAG)),
    ("unotv.com/salud/cofepris-actualiza-alerta", None,
     NO_URL.format(tag=TAG)),
]

PENDING_REMOVE = [
    ("ready-pac-foods-inc-recalls-four-salad-kits", None,
     "stale (%s): the FDA page is Ready Pac Foods' recall of February 8, "
     "2024 (Marketside / Ready Pac Bistro salad kits, Rizo-López cheese); "
     "the row is a 2026 news headline (\"Packaged Salad Recalled Over "
     "Listeria Risk\") attached to it by the Google News collector" % TAG),
]

URL_FIX = {
    "chequeado.com/el-explicador/la-anmat-ordeno-el-retiro-preventivo": dict(
        URL="https://www.argentina.gob.ar/noticias/retiro-del-mercado-nestle-argentina-sa",
        Date="2026-01-05",
        note=("[URL repaired %s: read on ANMAT's own notice, argentina.gob.ar "
              "\"Retiro del Mercado – NESTLÉ ARGENTINA S.A.\", published 05 de "
              "enero de 2026: NAN Optipro 1 c/HMO 400 g and 800 g and Alfamino "
              "400 g, possible cereulide (Bacillus cereus toxin) in a raw "
              "material; Date corrected from 2026-01-07 to the notice's own "
              "date] [previous URL: chequeado.com]" % TAG)),
    "capitalfm.co.ke/news/2026/03/nutricia-recalls-aptamil": dict(
        URL="https://comesacompetition.org/wp-content/uploads/2026/03/Consumer-alert-on-Unsafe-Infant-Milk.pdf",
        Date="2026-03-23",
        note=("[URL repaired %s: read on the COMESA Competition and Consumer "
              "Commission's own warning notice CCC/CP/CA/03/2026, dated 23 "
              "March 2026: Nutricia Aptamil Nutribiotik 2 and Aptajunior "
              "Nutribiotik 3 (800 g), 2,989 units, and Aptamil / Nursie after "
              "ONSSA's alert, cereulide; Date corrected from 2026-03-26 to "
              "the notice's own date] [previous URL: capitalfm.co.ke]" % TAG)),
}

CFIA_KEEP = "fromage-au-village-inc-brand-fleurs-ail-cheese-recalled"
CFIA_BRAND = "Le Fromage au Village, FreshFun Fantastic, Fromagerie Taïga"
CFIA_PRODUCT = (
    "Cheese products (RA-83051): Le Fromage au Village firm unripened "
    "cheeses (Le coeur du Village 150 g / 2.6 kg; Black Garlic, Garlic & "
    "Rosemary, Balsamic, Pepper & Maple, Dill, Vegetables, Chili, Le "
    "Marbré, Le Coloré, Le Blanc, 200 g), Le Cru du Clocher raw milk "
    "cheddar 160 g, Cheddar Fleurs d'ail and ail noir (retail), Fleurs "
    "d'ail garlic flower seasoning 160 g / 1.2 kg, Fromage en bloc; "
    "Fromagerie Taïga Black Garlic 500 g; FreshFun Fantastic cheese curds "
    "200 g")
CFIA_NOTE = (
    " [widened %s: CFIA RA-83051 (CFIA IDs 17690, 17696), original published "
    "date 2026-12-05, updated 2026-12-10 \"to include additional products\" "
    "and 2026-12-24 \"to include additional distribution\"; the separate "
    "2026-12-10 row for the same recall is archived as DUPLICATE]" % TAG)


def _hdr(ws):
    return [c.value for c in ws[1]]


def _matches(row_url, row_company, frag, company):
    if frag not in str(row_url or ""):
        return False
    return company is None or company.lower() in str(row_company or "").lower()


def _remove(ws, specs, archive, label):
    h = _hdr(ws)
    iu = h.index("URL") + 1
    ic = h.index("Company") + 1
    n = 0
    for r in range(ws.max_row, 1, -1):
        url, comp = ws.cell(r, iu).value, ws.cell(r, ic).value
        for frag, company, why in specs:
            if _matches(url, comp, frag, company):
                if archive is not None:
                    row = {h[i]: ws.cell(r, i + 1).value for i in range(len(h))}
                    row["__why__"] = why
                    archive.append(row)
                ws.delete_rows(r)
                n += 1
                print("  %s:%s removed (%s)" % (label, r, frag[-50:]))
                break
    return n


def main() -> int:  # noqa: C901
    import openpyxl
    wb = openpyxl.load_workbook(XLSX)

    # ---- 1. Rejected Status values ----------------------------------------
    rej = wb["Rejected"]
    hr = _hdr(rej)
    ist = hr.index("Status") + 1
    iat = hr.index("RejectedAt") + 1
    fixed = {"Rejected": 0, "date": 0, "pending": 0}
    for r in range(2, rej.max_row + 1):
        v = rej.cell(r, ist).value
        if v is None:
            continue
        s = str(v).strip()
        if s == "Rejected":
            rej.cell(r, ist).value = "rejected"
            fixed["Rejected"] += 1
        elif re.fullmatch(r"\d{4}-\d{2}-\d{2}", s) or hasattr(v, "year"):
            if not rej.cell(r, iat).value:
                rej.cell(r, iat).value = s[:10]
            rej.cell(r, ist).value = "rejected"
            fixed["date"] += 1
        elif s.lower().startswith("pending"):
            rej.cell(r, ist).value = "rejected"
            fixed["pending"] += 1
    print("Rejected Status: %d 'Rejected', %d date, %d pending* -> 'rejected'"
          % (fixed["Rejected"], fixed["date"], fixed["pending"]))

    # ---- 4. URL repairs and the CFIA widening (before rows move) ----------
    rec = wb["Recalls"]
    h = _hdr(rec)
    col = {k: h.index(k) + 1 for k in ("URL", "Date", "Notes", "Brand", "Product")}
    for r in range(2, rec.max_row + 1):
        url = str(rec.cell(r, col["URL"]).value or "")
        for frag, fx in URL_FIX.items():
            if frag in url:
                rec.cell(r, col["URL"]).value = fx["URL"]
                rec.cell(r, col["Date"]).value = fx["Date"]
                cur = str(rec.cell(r, col["Notes"]).value or "")
                rec.cell(r, col["Notes"]).value = (cur + " " + fx["note"]).strip()[:2000]
                print("  Recalls:%s URL repaired -> %s" % (r, fx["URL"][:60]))
        if CFIA_KEEP in url:
            rec.cell(r, col["Brand"]).value = CFIA_BRAND
            rec.cell(r, col["Product"]).value = CFIA_PRODUCT
            cur = str(rec.cell(r, col["Notes"]).value or "")
            if "widened %s" % TAG not in cur:
                rec.cell(r, col["Notes"]).value = (cur + CFIA_NOTE)[:2000]
            print("  Recalls:%s CFIA RA-83051 widened to all three brands" % r)

    # ---- 3. removals ------------------------------------------------------
    archive: list = []
    _remove(rec, REMOVE, archive, "Recalls")
    _remove(wb["Weekly_Review"], REMOVE, None, "Weekly_Review")
    # The nine RappelConso livestock-feed fiches the morning fix removed came
    # back into Weekly_Review on a stale row-merge (d3f744150); they are
    # archived already, so only the copies go. pipeline/xlsx_merge now holds
    # this sheet to the same resurrection guard as Recalls.
    _remove(wb["Weekly_Review"],
            [("fiche-rappel/%d/" % n, None, "") for n in range(24471, 24480)],
            None, "Weekly_Review")
    parch: list = []
    _remove(wb["Pending"], PENDING_REMOVE, parch, "Pending")

    for row in reversed(archive + parch):
        why = row.pop("__why__")
        out = []
        for c in hr:
            if c == "Status":
                out.append("DUPLICATE" if why.startswith("DUPLICATE") else "rejected")
            elif c == "RejectedBy":
                out.append(TAG)
            elif c == "RejectedAt":
                out.append(TODAY)
            elif c == "RejectReason":
                out.append(why)
            elif c == "ScrapedAt":
                out.append(row.get("ScrapedAt") or row.get("DateAdded") or "")
            else:
                out.append(row.get(c, ""))
        rej.append(out)
    print("Rejected: archived %d row(s)" % (len(archive) + len(parch)))
    print("RULINGS removed=%d pending_removed=%d" % (len(archive), len(parch)))

    wb.save(XLSX)
    wb.close()
    from pipeline.merge_master import mirror_json_from_xlsx
    mirror_json_from_xlsx(XLSX, JSON)
    print("recalls.json: mirrored from the Recalls sheet")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
