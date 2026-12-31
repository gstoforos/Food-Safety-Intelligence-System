"""Repair 2026-12-30 (evening pass).

Fourteen tests fail on main tonight (f1e1fb0 / 7718a7e). All fourteen are
the language and cleanup-stamp guards, firing on five RappelConso rows the
bots added on 29-30/12/2026 with the French text of the fiche still in
Product or Reason, and the "[needs cleanup: ...]" stamp still in Notes.

Each fiche was read on rappel.conso.gouv.fr tonight. Product and Reason are
translated from the fiche; brand names and the Label Rouge mark are kept as
printed; the French originals go into Notes; the stamp is removed. Applied
to every live sheet that holds the row (Recalls, Weekly_Review, Pending).

One row is also WRONG, not only untranslated: fiche 24533 (La Fabrique
Chez Vincent, artisanal fish soup, 890 g Weck glass jar, best before
01/12/2028). The bot published it as Listeria monocytogenes, Tier 1. The
fiche's reason is "Défaut de traitement thermique (risque de développement
de micro-organismes)" — a heat-treatment defect on a shelf-stable jar — and
its risk list names six organisms (Bacillus cereus, Clostridium botulinum,
Escherichia coli, Listeria monocytogenes, Salmonella spp., Staphylococcus
aureus), Listeria being only one of them. It is recorded the way the
register records the Maison Ginisty verrines of 28/12/2026 (operator ruling
2026-12-28): Pathogen "Loss of commercial sterility (heat-treatment
defect)", Tier 3; the fiche's organism list goes into Notes, not Reason
(a Reason naming organisms contradicts a non-microbial hazard class, which
the hazard-class guards refuse).

The Pending row (fiche 24499, THC gummies) is translated only; it stays in
Pending. Whether cannabinoid food is in scope is the operator's call.

Re-runnable: keyed on the fiche URL; a repaired row is skipped.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON_OUT = ROOT / "docs" / "data" / "recalls.json"
TAG = "repair 2026-12-30"
LIVE_SHEETS = ("Recalls", "Weekly_Review", "Pending")
_STAMP = re.compile(r"\s*\[needs cleanup:[^\]]*\]")


def _k(u) -> str:
    return re.sub(r"^https?://(www\.)?", "", str(u or "").strip().rstrip("/").lower())


#: fiche key -> {column: new value}, plus the note appended to Notes.
FIXES = {
    "rappel.conso.gouv.fr/fiche-rappel/24509/interne": ({
        "Product": "Label Rouge Atlantic smoked salmon, 2 slices "
                   "(saumon Atlantique fumé Label Rouge)",
        "Reason": "A microbiological test found Listeria monocytogenes in "
                  "this product",
    }, "[original product: \"SAUMON ATLANTIQUE FUME LABEL ROUGE\", reference "
       "\"LABEL ROUGE 2 tranches\" (fr)] [original reason (fr): \"Un contrôle "
       "microbiologique a mis en évidence, dans ce produit, la présence de "
       "Listeria monocytogenes.\"] [translated 2026-12-30 from the fiche]"),
    "rappel.conso.gouv.fr/fiche-rappel/24533/interne": ({
        "Product": "Artisanal fish soup, 890 g Weck glass jar "
                   "(soupe de poisson artisanale)",
        "Pathogen": "Loss of commercial sterility (heat-treatment defect)",
        "Reason": "Heat-treatment defect, with a risk of microbial growth, "
                  "on a shelf-stable glass jar",
        "Tier": 3,
    }, "[original product: \"soupes de poisson artisanale 890g\" (fr)] "
       "[original reason (fr): \"Défaut de traitement thermique (risque de "
       "développement de micro-organismes)\"] [risks listed on the fiche: "
       "Bacillus cereus, Clostridium botulinum, Escherichia coli, Listeria "
       "monocytogenes, Salmonella spp, Staphylococcus aureus] [notice detail: fiche ref. "
       "2026-12-0299; GTIN 3770004029129, lot 633616019, best before "
       "01/12/2028; Weck glass jar; sold 10/12/2026 to 14/12/2026 at "
       "E. Leclerc Soustons] [corrected 2026-12-30: was published as Listeria "
       "monocytogenes, Tier 1 — Listeria is one of six organisms the fiche "
       "lists for a heat-treatment defect on a shelf-stable jar; recorded as "
       "loss of commercial sterility, as the Maison Ginisty verrines of "
       "28/12/2026 (operator ruling 2026-12-28)] [translated 2026-12-30 from "
       "the fiche]"),
    "rappel.conso.gouv.fr/fiche-rappel/24519/interne": ({
        "Product": "Pork godiveaux (godiveaux de porc, pork forcemeat sausages)",
    }, "[original product: \"Godiveaux de porc\" (fr)] [original reason (fr): "
       "\"présence de salmonelle\"] [translated 2026-12-30 from the fiche]"),
    "rappel.conso.gouv.fr/fiche-rappel/24524/interne": ({
        "Product": "Herring salad (salade de harengs), use-by 31/12/2026 and "
                   "03/01/2027",
        "Reason": "Listeria monocytogenes",
    }, "[original product: \"SALADE DE HARENGS\" (fr)] [original reason (fr): "
       "\"LISTERIA\"] [translated 2026-12-30 from the fiche; reference field "
       "\"DLC 31/12/2026 DLC 03/01/2027\"]"),
    "rappel.conso.gouv.fr/fiche-rappel/24499/interne": ({
        "Product": "THC gummies 10 mg – USA – cola and pineapple flavor "
                   "(brown and yellow gummies, sold singly or by the lot, "
                   "unlabeled)",
        "Reason": "Presence of THC (delta-9-tetrahydrocannabinol): a food "
                  "containing cannabinoids, not authorized for sale",
    }, "[original product (fr): \"gomme thc 10 mg – usa – saveur coca et anans "
       "(gommes marron et jaune, vendues à l'unité ou par lot, sans "
       "étiquette)\"] [original reason (fr): \"Presence of thc "
       "(delta-9-tétrahydrocannabinol) : denrée alimentaire contenant des "
       "cannabinoïdes, non autorisée à la vente\"] [translated 2026-12-30; "
       "left in Pending — scope is the operator's call]"),
}


def repair(wb) -> int:
    n = 0
    for name in LIVE_SHEETS:
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if not {"URL", "Notes"} <= set(h):
            continue
        iu, inn = h.index("URL") + 1, h.index("Notes") + 1
        for r in range(2, ws.max_row + 1):
            key = _k(ws.cell(r, iu).value)
            if key not in FIXES:
                continue
            values, note = FIXES[key]
            for col, val in values.items():
                if col in h and ws.cell(r, h.index(col) + 1).value != val:
                    ws.cell(r, h.index(col) + 1).value = val
            cur = _STAMP.sub("", str(ws.cell(r, inn).value or ""))
            if "translated 2026-12-30" not in cur:
                cur = (cur.strip() + " " + note).strip()
            ws.cell(r, inn).value = re.sub(r"\s{2,}", " ", cur)[:3000]
            n += 1
            print(f"  {name}:{r}: repaired ({key[-20:]})")
    return n


def main() -> int:
    import openpyxl
    wb = openpyxl.load_workbook(XLSX)
    print(f"{TAG}: repairing {XLSX}")
    n = repair(wb)
    wb.save(XLSX)
    wb.close()
    from pipeline.merge_master import mirror_json_from_xlsx
    mirror_json_from_xlsx(XLSX, JSON_OUT)
    print(f"{TAG}: {n} row(s) repaired")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
