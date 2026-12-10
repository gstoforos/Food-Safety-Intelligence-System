# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-10.

WHAT WAS WRONG
==============
EIGHT TESTS WERE RED ON MAIN and every one of them named the same batch:
the FIVE rows the offline promoter published into Recalls at 04:27 UTC
today — the whole of today's publication — reached the register in French.

    fiche  Product                                           Reason
    24321  ballotine belle époque / de dinde                 Présence Listeria monocytogenes
    24319  ministou à la fourme d'ambert                     (English)
    24326  fromage de brebis au piment d'espelette / …       (English)
    24324  choucroute garnie 1 personne; …                   Listeria monocytogenes détectée - < 10 ufc / g
    24265  moules de bouchot (vente assistée)                Suite à la présence de la Salmonella spp. (…)

All five fiches were read on rappel.conso.gouv.fr before a word was
translated. Every one is a real Tier-1 recall and none is a false positive.

1. THE PRODUCTS are translated here by hand, which is the design: the
   RappelConso scraper leaves Product/Company/Brand in the source language
   on purpose and reviewer 3 stamps them for this pass.

2. THE REASONS ARE A CODE DEFECT, and it is a defect with three instances
   in one morning. scrapers/europe_eu/rappelconso.py already translates
   motif_rappel at emit time; its pattern table simply had no entry that
   could reach these three wordings:

     "Présence Listeria monocytogenes"
         The generic présence pattern REQUIRED "de"/"d'". RappelConso
         writes the motif without it. This is the identical miss that was
         found and fixed for détection/découverte on 2026-09-16 — the note
         there says in as many words that "`de`/`d'` is OPTIONAL" — and the
         présence half of the same shape was left behind for three months.
         `de` is now optional there too, with the same `(?!of\\s)` guard
         that keeps the rule idempotent on its own English output.

     "Listeria monocytogenes détectée - < 10 ufc / g"
         A PATHOGEN-FIRST motif: the organism leads and the verb follows.
         Every pattern in the table was anchored on a French head word, so
         none could reach it. A wildcard-head rule is added LAST in the
         table, after every head-anchored pattern, because first match
         wins. "ufc" — the French abbreviation for colony-forming units —
         is normalised to CFU as a unit symbol.

     "Suite à la présence de la Salmonella spp. (agent responsable de la
      salmonellose)"
         Two separate gaps in one string. The "Suite à la …" lead-in was
         unknown to a table anchored at ^, and the hazard carried a
         DEFINITE ARTICLE ("de la Salmonella") which the elision helper did
         not consume — so even a matching pattern would have emitted
         "Presence of la Salmonella spp.". Both are fixed: a head rule for
         the lead-in, and an optional-article helper ordered longest-first.
         The trailing disease gloss is listed as fixed DGCCRF boilerplate,
         written out per disease rather than as a wildcard so an unknown
         disease name is left in French for the next language test to find
         instead of being half-translated.

   tests/test_morning_fix_2026_12_10.py pins all three motifs, the
   idempotency of each new rule, and that the existing wordings still
   translate as before.

   THE REASONS BELOW ARE NOT HAND-WRITTEN. This script imports
   _translate_reason_fr_to_en from the patched scraper and runs the stored
   Reason through it, so the data this pass writes and the code that will
   handle tomorrow's fiche cannot drift apart. The expected English is
   asserted per row; a mismatch stops the script rather than writing a
   value nobody checked.

3. ONE OF THE FIVE IS NOT A NEW RECALL AT ALL — IT IS A DUPLICATE OF A ROW
   THIS REGISTER PUBLISHED YESTERDAY.

   fiche 24321 prints "Fiche réf. 2026-12-0086 • Version 2". Recalls row
   for fiche 24314, translated by yesterday's pass, prints "Fiche réf.
   2026-12-0086 • Version 1". Read today, the two fiches agree on every
   identifying field:

       GTIN             0207648000000          (both)
       Lot              "Vendu entre le 17/11/2026 et le 3/12/2026"
       Conditionnement  "Au rayon charcuterie coupe"
       Distributeur     "E.Leclerc Océane"
       Origine          "SUD LOIRE DISTRIBUTION E.LECLERC SUD LOIRE
                         DISTRIBUTION SAS"
       Motif            "Présence Listeria monocytogenes"

   One recall, two fiche numbers, two published rows, both in W50. The
   dashboard showed it twice and the W50 count was one too high.

   WHY NOTHING CAUGHT IT: identity in this register is URL-primary
   (merge_master._dedup_key), and RappelConso gives a re-issued notice a
   NEW fiche number while keeping its own "Fiche réf." reference. Two URLs,
   so two recalls, as far as every gate is concerned. The near-duplicate
   rule did not fire either, because the version-2 row arrived with its
   Product still in French and the version-1 row had been translated —
   the two strings no longer look alike.

   WHAT IS DONE HERE: the version-2 row (fiche 24321) is removed from
   Recalls — the commit message says "remove-rows", which is what
   tests/test_register_never_shrinks.py requires of any commit that lowers
   the count — and the version-1 row keeps the recall, because 08/12/2026
   is when this recall was first published and that is the date every
   window filter should see. Version 2 is recorded on the surviving row
   with its own URL, and an archive row carrying the verdict "duplicate"
   is appended to Rejected so tomorrow's scrape of fiche 24321 does not
   publish it a second time. Nothing is rewritten in any existing archive
   verdict; archives are append-only.

   WHAT IS NOT DONE HERE, AND IS GEORGE'S CALL: the fiche reference is not
   made part of identity. The RappelConso scraper already probes it
   (RappelConso.REF_FIELDS — "reference_fiche", "numero_de_la_fiche", …)
   and discards it, so the fix is real work: persist the reference, then
   teach merge_master to treat one reference as one recall. That changes
   the dedup key for the register's largest single source on the strength
   of one re-issued fiche, which is more than one morning pass should
   decide. Four candidate pairs of the same shape are in the morning
   message for ruling on.

NO OTHER ROW IS TOUCHED. No archive verdict is rewritten. The four
translated rows keep the regulator's own wording in Notes as
[original product: …] and [original Reason (fr): "…"], which is what the
dashboard shows on hover and searches.
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from typing import Dict, Tuple

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"

STAMPS = ("[needs cleanup: Product not in English]",
          "[needs cleanup: Reason not in English]",
          "[needs cleanup: Company/Brand not in English]")

READ_TODAY = ("read today on the fiche itself at "
              "https://rappel.conso.gouv.fr/fiche-rappel/%s/interne")

# ── the four rows that stay, with the English Product read off the fiche ──
#
# PRODUCT RULES APPLIED: the food description is translated; brand names,
# protected designations (Fourme d'Ambert AOP, Piment d'Espelette AOP) and
# the fiche's own lot/packaging wording are kept as written; nothing is
# added that the fiche does not say.
#
# EXPECTED_REASON is what the patched scraper's translator must return for
# the stored French Reason. It is asserted, not written blind.
TRANSLATIONS: Tuple[Tuple[str, str, str, str], ...] = (
    (
        "24319",
        "Ministou with Fourme d'Ambert",
        "",                     # Reason already English on this row
        "[morning fix 2026-12-10: Product put into English, "
        + READ_TODAY % "24319" +
        ". Printed on that page: Marque 'Le Batistou', 'Ministou à la "
        "fourme d'Ambert', 'Rappel émis par: SOCIETE LE BATISTOU', Motif "
        "'Présence de Listeria', Risques 'Listeria monocytogenes (agent "
        "responsable de la listériose)', date 09/12/2026. 'Ministou' is "
        "the firm's own product name and is kept as written; Fourme "
        "d'Ambert is a protected designation (AOP) and is kept as written. "
        "The Reason was already in English and is untouched. Cleanup stamp "
        "removed.]"),
    (
        "24326",
        "Sheep's milk cheese with Piment d'Espelette "
        "(Don Andrés “Queso de Oveja con Piment d'Espelette”)",
        "",                     # Reason already English on this row
        "[morning fix 2026-12-10: Product put into English, "
        + READ_TODAY % "24326" +
        ". Printed on that page: Marque 'Don Andrés', 'Fromage de Brebis "
        "au piment d'Espelette / Don Andrés Queso de Oveja con Piment "
        "d'Espelette', 'Origine de la fiche: SOCIETE DES PRODUITS LAITIERS "
        "DE L'OUEST SPLO', Motif 'Listeria monocytogenes', Risques "
        "'Listeria monocytogenes (agent responsable de la listériose)', "
        "Catégorie 'Lait et produits laitiers', date 09/12/2026. The fiche "
        "names one cheese twice, in French and in the brand's own Spanish; "
        "the French half is translated and the Spanish half kept as the "
        "brand writes it, because the fiche does not say they are two "
        "products. Piment d'Espelette is a protected designation (AOP) and "
        "is kept as written. Cleanup stamp removed.]"),
    (
        "24324",
        "Choucroute garnie (sauerkraut with cured meats), 1-person "
        "portion; choucroute garnie, 2-person portion",
        "Listeria monocytogenes detected - < 10 CFU/g",
        "[morning fix 2026-12-10: Product and Reason put into English, "
        + READ_TODAY % "24324" +
        ". Printed on that page: Marque 'COCHONNAILLES DU HAUT BOIS', "
        "'CHOUCROUTE GARNIE 1 ET 2 PERSONNES', models 'choucroute garnie 1 "
        "personne choucroute garnie 2 personnes', 'Origine de la fiche: "
        "CHB CHB', Distributeurs Auchan, Carrefour, Intermarché, Leclerc, "
        "Motif 'Listeria monocytogenes détectée - < 10 ufc / g', Risques "
        "'Listeria monocytogenes (agent responsable de la listériose)', "
        "date 09/12/2026. 'Choucroute garnie' is kept and glossed rather "
        "than replaced, because it is the dish's name on the label. The "
        "measured result is carried across unchanged — < 10 — with ufc "
        "read as the French abbreviation for colony-forming units. Cleanup "
        "stamp removed.]"),
    (
        "24265",
        "Bouchot mussels (sold at the service counter)",
        "Following the presence of Salmonella spp. "
        "(the agent responsible for salmonellosis)",
        "[morning fix 2026-12-10: Product and Reason put into English, "
        + READ_TODAY % "24265" +
        ". Printed on that page: Marque 'AUCHAN LE POISSONNIER', 'MOULES "
        "DE BOUCHOT (Vente ASSISTÉE)', 'Origine de la fiche: AUCHAN RETAIL "
        "SERVICES AUCHAN', Motif 'Suite à la présence de la Salmonella spp "
        "(agent responsable de la salmonellose)', Risques 'Salmonella spp "
        "(agent responsable de la salmonellose)', date 09/12/2026. "
        "'Moules de bouchot' is the French name for mussels grown on "
        "bouchot posts and is translated as such. 'Vente assistée' is the "
        "served counter, not a lot code. Cleanup stamp removed.]"),
)

# ── the duplicate ────────────────────────────────────────────────────────
DUP_FICHE = "24321"            # Fiche réf. 2026-12-0086 • Version 2
KEEP_FICHE = "24314"           # Fiche réf. 2026-12-0086 • Version 1
DUP_URL = "https://rappel.conso.gouv.fr/fiche-rappel/24321/interne"

KEEP_NOTE = (
    " [morning fix 2026-12-10: RappelConso RE-ISSUED this recall as "
    "'Fiche réf. 2026-12-0086 • Version 2' on 09/12/2026 under a new fiche "
    "number, " + DUP_URL + ", and the scrape fleet published that version "
    "as a SECOND Recalls row at 04:27 UTC today. Both fiches were read "
    "today and agree on every identifying field — GTIN 0207648000000, Lot "
    "'Vendu entre le 17/11/2026 et le 3/12/2026', Conditionnement 'Au "
    "rayon charcuterie coupe', Distributeur 'E.Leclerc Océane', Origine "
    "'SUD LOIRE DISTRIBUTION E.LECLERC SUD LOIRE DISTRIBUTION SAS', Motif "
    "'Présence Listeria monocytogenes' — so they are one recall. THIS row "
    "keeps it: 08/12/2026 is when the recall was first published, which is "
    "the date the daily, weekly and monthly windows should see. The "
    "version-2 row was removed from Recalls and its verdict recorded in "
    "Rejected as a duplicate. Nothing on this row is otherwise changed.]")

DUP_REJECT_REASON = (
    "duplicate: Fiche réf. 2026-12-0086 Version 2 of a recall already "
    "PUBLISHED in Recalls under fiche 24314 (Version 1, 08/12/2026)")
DUP_REJECT_NOTE = (
    "[morning fix 2026-12-10: SUPERSEDED — duplicate, and the published "
    "copy wins. RappelConso re-issued fiche réf. 2026-12-0086 as Version 2 "
    "on 09/12/2026 under fiche number 24321; Version 1 is published in "
    "Recalls under fiche 24314 since 08/12/2026. Both fiches were read "
    "today and agree on GTIN 0207648000000, the selling-period Lot line, "
    "Conditionnement, Distributeur, Origine and Motif. Identity in this "
    "register is URL-primary, so a re-issue under a new fiche number is "
    "invisible to every gate; this archive row is what stops the next "
    "scrape of fiche 24321 publishing the recall a third time. Recorded as "
    "an archive verdict, not a deletion of the recall — the recall itself "
    "stays published on its Version 1 row.]")


def _trans():
    """Import the patched scraper's Reason translator, by path."""
    spec = importlib.util.spec_from_file_location(
        "_rc_for_repair", ROOT / "scrapers" / "europe_eu" / "rappelconso.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["_rc_for_repair"] = mod
    spec.loader.exec_module(mod)
    return mod._translate_reason_fr_to_en


def _cells(ws) -> Dict[str, int]:
    head = [str(c.value) for c in ws[1]]
    return {name: head.index(name) + 1 for name in head}


def _strip_stamps(notes: str) -> str:
    for stamp in STAMPS:
        notes = notes.replace(stamp, "")
    return " ".join(notes.split())


def _find_rows(ws, col, fiche: str):
    out = []
    for r in range(2, ws.max_row + 1):
        url = str(ws.cell(r, col["URL"]).value or "")
        if f"/fiche-rappel/{fiche}/" in url.lower():
            out.append(r)
    return out


def translate_rows(wb) -> int:
    """Put Product (and Reason, where French) into English on four rows."""
    translate = _trans()
    ws = wb["Recalls"]
    col = _cells(ws)
    done = 0
    for fiche, en_product, expected_reason, note in TRANSLATIONS:
        rows = _find_rows(ws, col, fiche)
        if len(rows) != 1:
            raise SystemExit(
                f"expected exactly 1 Recalls row for fiche {fiche}, found "
                f"{len(rows)} — main has moved under this repair; nothing "
                f"written")
        r = rows[0]
        notes = str(ws.cell(r, col["Notes"]).value or "")
        if "[morning fix 2026-12-10" in notes:
            print(f"  fiche {fiche}: already repaired by this script")
            continue
        product = str(ws.cell(r, col["Product"]).value or "")
        reason = str(ws.cell(r, col["Reason"]).value or "")
        bits = [_strip_stamps(notes), note, f"[original product: {product}]"]

        if expected_reason:
            got = translate(reason)
            if got != expected_reason:
                raise SystemExit(
                    f"fiche {fiche}: the scraper's translator returned\n"
                    f"  {got!r}\nbut this pass expected\n"
                    f"  {expected_reason!r}\n"
                    f"The code and the data must agree — nothing written.")
            ws.cell(r, col["Reason"]).value = expected_reason
            bits.append(f"[original Reason (fr): \"{reason}\"]")

        ws.cell(r, col["Product"]).value = en_product
        ws.cell(r, col["Notes"]).value = " ".join(b for b in bits if b)
        if "LastUpdated" in col:
            ws.cell(r, col["LastUpdated"]).value = "2026-12-10"
        done += 1
        print(f"  fiche {fiche}: Product"
              f"{' + Reason' if expected_reason else ''} -> English")
    return done


def drop_duplicate(wb) -> int:
    """Remove the Version-2 row and record the verdict in Rejected."""
    ws = wb["Recalls"]
    col = _cells(ws)

    keep = _find_rows(ws, col, KEEP_FICHE)
    if len(keep) != 1:
        raise SystemExit(
            f"expected exactly 1 Recalls row for the surviving fiche "
            f"{KEEP_FICHE}, found {len(keep)} — main has moved; nothing "
            f"written")
    dup = _find_rows(ws, col, DUP_FICHE)
    if not dup:
        print(f"  fiche {DUP_FICHE}: already removed by this script")
        return 0
    if len(dup) != 1:
        raise SystemExit(
            f"expected at most 1 Recalls row for fiche {DUP_FICHE}, found "
            f"{len(dup)} — main has moved; nothing written")

    # 1. the surviving row says what happened, before the removal.
    kn = str(ws.cell(keep[0], col["Notes"]).value or "")
    if "morning fix 2026-12-10" not in kn:
        ws.cell(keep[0], col["Notes"]).value = (kn + KEEP_NOTE).strip()
        if "LastUpdated" in col:
            ws.cell(keep[0], col["LastUpdated"]).value = "2026-12-10"

    # 2. the archive verdict, appended — never an edit of an existing one.
    row = {str(c.value): ws.cell(dup[0], i + 1).value
           for i, c in enumerate(ws[1])}
    rej = wb["Rejected"]
    rcol = _cells(rej)
    out = [None] * len(rcol)
    for name, idx in rcol.items():
        if name in row:
            out[idx - 1] = row[name]
    def put(name, value):
        if name in rcol:
            out[rcol[name] - 1] = value
    put("Notes", _strip_stamps(str(row.get("Notes") or "")) + " "
        + DUP_REJECT_NOTE)
    put("Status", "rejected")
    put("RejectedBy", "morning fix pass 2026-12-10")
    put("RejectedAt", "2026-12-10")
    put("RejectReason", DUP_REJECT_REASON)
    rej.append(out)

    # 3. the duplicate leaves Recalls.
    ws.delete_rows(dup[0], 1)
    print(f"  fiche {DUP_FICHE}: removed from Recalls, verdict in Rejected")
    return 1


def main() -> int:
    import openpyxl
    from pipeline.merge_master import mirror_json_from_xlsx

    wb = openpyxl.load_workbook(XLSX)
    translated = translate_rows(wb)
    removed = drop_duplicate(wb)
    wb.save(XLSX)
    wb.close()
    print(f"TRANSLATED={translated}  DUPLICATE_ROWS_REMOVED={removed}")
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
