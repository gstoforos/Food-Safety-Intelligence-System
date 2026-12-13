# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-13.

The full suite was RED on main this morning: 16 failures across 11 files.
Every one is a data defect; two of them are a non-food row and a double-
counted recall sitting on the public dashboard. All 16 are cleared here.

WHAT THIS SCRIPT DOES, AND WHY EACH EDIT IS SAFE
------------------------------------------------
1. REMOVES the NCC (ZA) row of 2026-12-12 — Honda Motor Southern Africa
   (Pty) Ltd, "Honda Accord and Civic vehicles", Pathogen "Foreign material
   (metal)", URL thencc.org.za/product-safety-recalls-3180-honda-accord-and-
   civic-vehicles/ — from Recalls and from its Weekly_Review copy.

   It is a Takata-type AIRBAG INFLATOR recall. The row's own Reason, as the
   collector stored it, reads "Passenger-side airbag inflator propellant can
   degrade … metal fragments may pass through the airbag cushion material
   and enter the vehicle cabin, possibly causing serious injury or fatality
   to vehicle occupants." Nobody eats it. It fails R1 (food only).

   Every non-food rule in _publish_gate was vacuous on it: the DURABLE GOODS
   list holds "passenger car", which is not South Africa's wording and does
   not reach "vehicles", "airbag" or "inflator"; the lists beside it are
   COSMETICS and CLEANING CHEMICALS. And rule 1 — the empty-Pathogen rule
   that the 2026-10-04 note credits with having "stopped the car, the bath
   toy and the lamp oil" — could not help, because the confirm agent's own
   self-repair had filled Pathogen from the same sentence:

       [confirm-agent self-repair: Pathogen was empty and the hazard is
        named in the row's own text — filled 'Foreign material (metal)'
        (matched 'metal')]

   The "metal" it matched is the metal fragments of a rupturing inflator.
   The CODE hole is closed today in pipeline/_publish_gate.py
   (_non_food_vehicle_blockers) and at the Pending doorway in
   pipeline.merge_master.validate_pending_row, imported and not copied.
   Pinned by tests/test_morning_fix_2026_12_13.py.

2. REMOVES the RappelConso row of 2026-12-09 — E.Leclerc Océane, "ballotine
   belle époque / de dinde", Listeria monocytogenes, Tier 1, fiche 24321 —
   from Recalls and from Weekly_Review, for the SECOND time.

   It is "Fiche réf. 2026-12-0086 • Version 2" of the recall published under
   fiche 24314 (Version 1, 08/12/2026). The pass of 2026-12-10 removed it
   and archived it in Rejected with RejectReason "duplicate: Fiche réf.
   2026-12-0086 Version 2 of a recall already PUBLISHED in Recalls under
   fiche 24314". On 2026-12-11 it was published again, so the register
   counted one recall twice and inflated W50, and docs/data/recalls.json —
   which advfood.tech/fsis-recalls reads — showed it twice.

   WHY IT CAME BACK. Its own Notes record the path:

       [re-promotion allowed 2026-09-30: was archived as 'morning fix pass
        2026-12-10: duplicate: … | e', which _url_guard reads as a statement
        about REACHABILITY and not about whether the notice exists]

   merge_master.load_rejected_urls hands the re-promotion guards
   f"{by}: {why} | {notes}", and _url_guard.reject_refusal searched the
   WHOLE folded string for a not-found phrase. The not-found phrase was in
   Notes, where it is a REFUSED reviewer claim that _url_guard itself
   overruled and recorded:

       [url-guard 2026-12-10: reviewer 1 tried to reject this row as 'No
        official recall page found for the given product and hazard';
        refused — the official URL is on the row.]

   So a quotation of a rejection that never stood unbarred an operator's
   duplicate verdict. transport_refusal has read only the verdict segment
   since 2026-12-06, and its header says why; the not-found test did not.
   Fixed at that choke point today, measured over all 6,674 archive rows,
   and pinned. The archive row is also stamped UPHELD here, so the row
   cannot return through the generic exception either.

3. TRANSLATES eight published rows and clears their nine cleanup stamps.
   Every field was read on the regulator's own page TODAY and the original
   is kept in Notes as [original product: …] / [original company: …] /
   [original Reason (fr|ja): "…"]. No lot, weight, date, GTIN or
   measurement is written that the page does not print.

     RappelConso fiche 24389  Toque du chef tortillas (C. botulinum)
     RappelConso fiche 24376  Maître Coq turkey mince (Salmonella)
     RappelConso fiche 24388  Auchan tortilla chorizo (C. botulinum)
     RappelConso fiche 24383  Lustucru egg noodles (glass)
     RappelConso fiche 24377  Le Fourgon raw cashews (glass)
     RappelConso fiche 24378  Le Fourgon muesli / filled cereals (glass)
     RappelConso fiche 24379  Le Fourgon alphabet pasta (glass)
     CAA (JP) 00000036271     Lopia Goshogawara, dried young sardines
     CFIA RA-83099            Coalho cheese (Staphylococcus aureus)

   Two of these are more than a translation and are called out:

   a. Fiche 24389's Product held "saveur nature; saveur oignons" — the
      fiche's "Noms des modèles ou références" field, not a product name.
      The fiche's own heading reads "Tortilla" and its references are
      "Saveur Nature, Saveur Oignons". Product is rewritten to name the
      food and keep both references.

   b. The CFIA row carried Company AND Brand "Fromage coalho" — the French
      page's product name, not a firm — and Product "coupé, sans brochettes
      et Fromage Coalho Dadinho en raison de la bactérie Staphylococcus
      aureus", a fragment of the French page title. CFIA's own English
      notice for the same recall (RA-83099, CFIA ID 17645, published
      2026-12-11, recall date 2026-12-08, Class 2, distributed in British
      Columbia), read today, names the recalling firm "FD Wow Food Inc."
      and prints Brand "None". Company is set to the firm, Brand cleared,
      Product set to the two products CFIA lists with the codes it prints.
      The row keeps its French URL: it is the regulator's own per-recall
      page for this recall and R3 is satisfied: the English page is cited in
      Notes as where the firm name was read.

   RASFF rows are NOT touched. pipeline._language.REASON_VERBATIM_SOURCES
   exempts them by house rule, and the Polish and French-spelled Reasons on
   the RASFF rows of 2026-12-11 are correct as published. The RASFF Company
   format ("Origin: X | Notifying: Y") is untouched everywhere.

4. REJECTS the Pending CFIA English copy of the Coalho recall as a language
   copy of the row repaired in 3b — one recall, one row. This also clears
   the Region defect it carried ("British Columbia", a distribution area in
   a continent-bucket column), which was one of the 16 failures.

5. FIXES Region on Weekly_Rejected — "Alberta, British Columbia, Manitoba,
   Saskatchewan" -> "North America", the province list moved into Notes.
   Region is a continent bucket; merge_master.apply_label_aliases normalises
   this at the writer from the row's own Country, so only rows already in
   the workbook need this.

6. REJECTS the Pending CFIA "Frozen Chopped Cilantro" row. Its Date held
   2026-12-12 — the SCRAPE date. CFIA's own notice, read today, prints
   "Original published date: 2025-04-23" (RA-77320, CFIA ID 16536, Class 3,
   Ontario, firm "La cie McCormick Canada Co."). The recall is from April
   2025, so it is outside the register's window and R4 refuses it. The true
   date and the firm are written into the archive row so the next pass need
   not re-read the page.

7. REPAIRS three Pending rows blocked on a field, each read on the
   authority's own page today, so the offline promoter can decide them:

     FDA raw-shrooms   Date 2026-12-03, Pathogen "Amanita muscaria".
                       The notice reads "Raw Shrooms is recalling all Raw
                       Shrooms Rest Blend Gummies because they contain
                       Amanita muscaria"; the page names muscimol, ibotenic
                       acid and muscarine. A biotoxin, in scope by R6.
     FDA yellow-dock   Date 2026-12-11, Company "Hanscomb & Marra, Inc.",
                       Brand "San Francisco Herb Company", Product "Yellow
                       Dock Root, Item# 396, Lot 180, Net Wt. 16 oz (454 g)",
                       Pathogen "Salmonella". NOT a duplicate of the
                       published FDA Yellow Dock Root row of 2026-11-17,
                       which is a different firm (Larbi Inc. / Herb to Body)
                       on its own FDA permalink.
     AGES rosinen      Date 2026-08-28, Company "Glatz International GmbH",
                       Product "Raisins (Farmer's Country), 500 g, lot
                       L212-26, best before 06/2027", Pathogen
                       "Ochratoxin A". Company had the agency's own page
                       section heading "Produktwarnungen & Produktrückrufe"
                       in it and Product held the bare string "AGES"; the
                       manufacturer was already in the row's own Notes and
                       is confirmed on the AGES product page read today.

   None of these is promoted here. promote_gate_passing decides them on its
   own rules after this script runs, which is the house order.

NOT CHANGED, DELIBERATELY
-------------------------
*  The Ministero della Salute Biotrade "Serenity+" lithium row stays in
   Pending. Its Reason carries three identifier-shaped strings — "Recall ID
   JDN-4598-126, HGD-2366-214, FJH-1643-467" — of a shape no Italian
   richiamo prints, and the same strings are in a Weekly_Rejected copy
   whose own RejectionReason says "treat as UNAUDITED, not as a confirmed
   rejection". The cartello PDF could not be read from here today, so the
   identifiers are unverified. Teaching tools/alert_vocab.py the word
   "lithium" would publish the row — and an unverified identifier in a
   published Reason is the prompt-example-copied-into-data defect. It is
   George's call whether to publish the recall and strip the identifiers.
*  Three FSA (UK) Pending rows (Tesco mozzarella orzo salad, O'Brien ham,
   Greencore pasta) have an empty Date. Two pages read today date them
   25 Aug 2026 (FSA-PRIN-41-2026) and 7 Aug 2026 (FSA-PRIN-38-2026); the
   third would not open. They are AUGUST alerts, and the Greencore URL
   already carries an archive row. Whether four-month-old alerts should
   enter the register now is a scope decision, not a repair.
*  The ten structural URL problems pipeline.verify_urls reports are all
   Jan–Apr 2026 rows citing a news host as the regulator. Pre-existing
   backlog, untouched here.
*  reject_refusal's in-scope-hazard test still reads the whole folded
   string. It is the same shape as the not-found defect fixed today, but no
   row in this workbook turns on it, so it is reported rather than changed
   on an unmeasured hunch.
"""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON_MIRROR = ROOT / "docs" / "data" / "recalls.json"

TODAY = "2026-12-13"
STAMP = "morning fix 2026-12-13"

HONDA = ("https://thencc.org.za/product-safety-recalls-3180-honda-accord-"
         "and-civic-vehicles/")
BALLOTINE = "https://rappel.conso.gouv.fr/fiche-rappel/24321/interne"
COALHO_FR = ("https://recalls-rappels.canada.ca/fr/avis-rappel/rappel-"
             "fromage-coalho-coupe-sans-brochettes-et-fromage-coalho-"
             "dadinho-en-raison")
COALHO_EN = ("https://recalls-rappels.canada.ca/en/alert-recall/coalho-"
             "cheese-cut-no-skewers-and-dadinho-coalho-cheese-recalled-due-"
             "staphylococcus")
CILANTRO = ("https://recalls-rappels.canada.ca/en/alert-recall/frozen-"
            "chopped-cilantro-recalled-due-pieces-wood")

#: Published rows removed from Recalls. {URL: RejectReason}
REMOVALS = {
    HONDA: (
        "non_food_vehicle_recall — a Takata-type passenger-side AIRBAG "
        "INFLATOR recall of Honda Accord and Civic cars. The row's own "
        "Reason names the inflator, the airbag cushion, the vehicle cabin "
        "and vehicle occupants. R1 is food only. Refused at the publish "
        "gate and at the Pending doorway from 2026-12-13 by "
        "_publish_gate._non_food_vehicle_blockers; the rule the register "
        "had held 'passenger car', which is not the NCC's wording, and "
        "rule 1 was disarmed because the confirm agent's self-repair had "
        "filled Pathogen with 'Foreign material (metal)' off the words "
        "'metal fragments' in the airbag sentence."),
    BALLOTINE: (
        "duplicate: Fiche réf. 2026-12-0086 Version 2 of the recall "
        "PUBLISHED in Recalls under fiche 24314 (Version 1, 08/12/2026). "
        "REMOVED A SECOND TIME — the 2026-12-10 pass removed and archived "
        "it, and _url_guard.reject_refusal re-promoted it on 2026-12-11 by "
        "matching a not-found phrase that sits in this row's NOTES, where "
        "it is a reviewer claim _url_guard itself refused, and not in the "
        "verdict. The not-found test reads the verdict segment only from "
        "2026-12-13, as transport_refusal has since 2026-12-06."),
}

REMOVAL_NOTES = {
    HONDA: (f"[{STAMP}: REMOVED FROM Recalls — not a food. Vehicle airbag "
            f"recall; R1 is food only. This rejection is a verdict on the "
            f"row's subject and stands: it is not answered by a field "
            f"repair, a reachability reading or a later SUPERSEDED marker.]"),
    BALLOTINE: (f"[{STAMP}: REMOVED FROM Recalls — duplicate of fiche 24314, "
                f"for the second time. This rejection stands.]"),
}

#: Archive rows stamped so neither removal can be re-promoted again.
ARCHIVE_UPHELD = {
    BALLOTINE: (f"[UPHELD {STAMP} — the published copy was removed again; "
                f"this rejection stands. One recall, one row: fiche 24314 "
                f"is the published copy.]"),
}

#: Published-row field repairs. Every value was read on the page named.
TRANSLATIONS = {
    "https://rappel.conso.gouv.fr/fiche-rappel/24389/interne": {
        "product": ('Tortillas, references "Saveur Nature" and "Saveur '
                    'Oignons", GTIN 4335619209497 and 4335619209480, all lots'),
        "reason": ("An analysis found the presence of Clostridium botulinum "
                   "(the agent responsible for botulism)"),
        "notes": (f"[{STAMP}: fiche 24389 read today. Product held the "
                  f"fiche's \"Noms des modèles ou références\" field, not a "
                  f"product name; the fiche's own heading is \"Tortilla\". "
                  f"Origine de la fiche: LIDL. Nature juridique: Volontaire "
                  f"(sans arrêté préfectoral).] "
                  f"[original product: saveur nature; saveur oignons] "
                  f"[original Reason (fr): \"Une analyse a mis en évidence "
                  f"la présence de Clostridium botulinum (agent responsable "
                  f"du botulisme)\"]"),
    },
    "https://rappel.conso.gouv.fr/fiche-rappel/24376/interne": {
        "product": ("Turkey mince for cooking (hâché à cuisiner à la dinde), "
                    "350 g tray, GTIN 3230890051777, lot 26341"),
        "notes": (f"[{STAMP}: fiche 24376 read today. Marque: MAITRE COQ. "
                  f"Origine de la fiche: ARRIVE SAS. Motif: \"Détection de "
                  f"Salmonelle\".] "
                  f"[original product: hache a cuisiner a la dinde, "
                  f"barquette 350g]"),
    },
    "https://rappel.conso.gouv.fr/fiche-rappel/24388/interne": {
        "product": ("Spanish-style potato tortilla with chorizo (Auchan La "
                    "Cocina en España), 500 g, GTIN 3596710529575, lot 01171"),
        "reason": "Suspected presence of Clostridium botulinum",
        "notes": (f"[{STAMP}: fiche 24388 read today. Marque: Auchan. "
                  f"Origine de la fiche: AUCHAN RETAIL SERVICES.] "
                  f"[original product: auchan la cocina en espana tortilla "
                  f"chorizo 500g] "
                  f"[original Reason (fr): \"suspicion de présence de "
                  f"Clostridium botulinum\"]"),
    },
    "https://rappel.conso.gouv.fr/fiche-rappel/24383/interne": {
        "product": ("Egg noodles (nouilles aux œufs) in a returnable glass "
                    "jar, lot 208009"),
        "reason": "Suspected presence of pieces of glass",
        "notes": (f"[{STAMP}: fiche 24383 read today. Marque: LUSTUCRU. "
                  f"Origine de la fiche: PASTACORP SAS. The fiche prints no "
                  f"GTIN.] "
                  f"[original product: nouilles aux œufs lustucru en bocal "
                  f"verre réemployé] "
                  f"[original Reason (fr): \"suspicion de présence de "
                  f"morceaux de verre\"]"),
    },
    "https://rappel.conso.gouv.fr/fiche-rappel/24377/interne": {
        "product": ("Raw cashew nuts (noix de cajou crues), 200 g, GTIN "
                    "3760377560725, lot 180039"),
        "reason": "Suspected presence of pieces of glass.",
        "notes": (f"[{STAMP}: fiche 24377 read today. Marque: Le Fourgon.] "
                  f"[original Reason (fr): \"Suspicion de présence de "
                  f"morceaux de verre.\"]"),
    },
    "https://rappel.conso.gouv.fr/fiche-rappel/24378/interne": {
        "product": ("Crunchy chocolate muesli, 400 g (GTIN 3760377560862, "
                    "lot 230002); chocolate-filled cereals, 240 g (GTIN "
                    "3760377560848, lot 225002)"),
        "reason": "Suspected presence of pieces of glass",
        "notes": (f"[{STAMP}: fiche 24378 read today. Marque: Le Fourgon.] "
                  f"[original product: muesli croustillant au chocolat - "
                  f"400g - le fourgon; céréales fourrées au chocolat - 240g "
                  f"- le fourgon] "
                  f"[original Reason (fr): \"Suspicion de présence de "
                  f"morceaux de verre\"]"),
    },
    "https://rappel.conso.gouv.fr/fiche-rappel/24379/interne": {
        "product": ("Alphabet pasta (pâtes alphabet), 250 g, GTIN "
                    "3760377561432, lot 350014"),
        "reason": "Suspected presence of pieces of glass",
        "notes": (f"[{STAMP}: fiche 24379 read today. Marque: Le Fourgon.] "
                  f"[original product: pâtes alphabet - le fourgon - 250g] "
                  f"[original Reason (fr): \"Suspicion de présence de "
                  f"morceaux de verre\"]"),
    },
    "https://www.recall.caa.go.jp/result/detail.php?rcl=00000036271&screenkbn=01":
    {
        "company": "Lopia (Goshogawara store)",
        "brand": "Lopia",
        "product": "Dried young sardines (shirasu-boshi)",
        "reason": ("Possible admixture of a fish species suspected to be "
                   "pufferfish fry"),
        "notes": (f"[{STAMP}: CAA detail page 00000036271 read today. The "
                  f"page prints no English name for the firm and no 事業者名 "
                  f"field; the firm appears only in the title. Lopia is the "
                  f"chain's own English name and 五所川原店 is its "
                  f"Goshogawara store, so Company is the standard "
                  f"romanisation per the operator rule of 2026-10-01. "
                  f"対応開始日 2026年12月09日; listing 掲載日 2026/12/10.] "
                  f"[original company: ロピア（五所川原店）] "
                  f"[original brand: ロピア（五所川原店）] "
                  f"[original product: しらす干し] "
                  f"[original Reason (ja): \"ふぐの稚魚と疑われる魚種の混入"
                  f"のおそれ\"]"),
    },
    COALHO_FR: {
        "company": "FD Wow Food Inc.",
        "brand": "",
        "product": ("Coalho Cheese - Cut, No Skewers; Dadinho Coalho Cheese "
                    "— variable size, codes 2027JA27 and 1027.4"),
        "notes": (f"[{STAMP}: Company and Brand both held \"Fromage "
                  f"coalho\", the French page's product name and not a firm, "
                  f"and Product held a fragment of that page's title. CFIA's "
                  f"own English notice for this recall was read today — "
                  f"{COALHO_EN} — RA-83099, CFIA ID 17645, published "
                  f"2026-12-11, recall date 2026-12-08, Class 2, distributed "
                  f"in British Columbia. It names the recalling firm \"FD "
                  f"Wow Food Inc.\" and prints Brand \"None\". The row keeps "
                  f"its French URL: it is CFIA's own per-recall page for "
                  f"this recall.] "
                  f"[original company: Fromage coalho] "
                  f"[original brand: Fromage coalho] "
                  f"[original product: coupé, sans brochettes et Fromage "
                  f"Coalho Dadinho en raison de la bactérie Staphylococcus "
                  f"aureus]"),
    },
}

#: Pending rows rejected outright. {URL: RejectReason}
PENDING_REJECTIONS = {
    COALHO_EN: (
        "duplicate_language_copy — CFIA publishes this recall (RA-83099, "
        "CFIA ID 17645) at an English and a French per-recall URL with "
        "different slugs. The French copy is PUBLISHED in Recalls and was "
        "repaired today from this English page: Company \"FD Wow Food "
        "Inc.\", the two product names and the codes 2027JA27 / 1027.4. One "
        "recall, one row. This copy carried Region \"British Columbia\", a "
        "distribution area in a continent-bucket column, which is why it "
        "could not promote."),
    CILANTRO: (
        "scrape_date_in_date_and_out_of_window — Date held 2026-12-12, the "
        "day the official-feed collector read the page. CFIA's own notice, "
        "read today, prints \"Original published date: 2025-04-23\" "
        "(RA-77320, CFIA ID 16536, Class 3, Ontario, recalling firm \"La cie "
        "McCormick Canada Co.\", brand \"None (Prepared by Supherb Farms)\", "
        "Frozen Chopped Cilantro 2 lbs / 4 x 8 oz, UPC 00080731174270, lot "
        "003485-12.13.24, use by DEC 12 26, hazard \"Food - Extraneous "
        "Material\", pieces of wood). An April 2025 recall is outside the "
        "register's window, so R4 refuses it. The row was also blocked on an "
        "empty Company; the firm is recorded here so the next pass need not "
        "re-read the page."),
}

#: Pending field repairs, each value read on the authority's own page today.
PENDING_FIELD_FIXES = {
    ("https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/"
     "raw-shrooms-recalls-rest-blend-gummies-due-possible-health-risk"): {
        "date": "2026-12-03",
        "company": "Raw Shrooms",
        "brand": "Raw Shrooms",
        "product": "Rest Blend Gummies, five gummies per bottle",
        "reason": ("The product contains Amanita muscaria, which may cause "
                   "poisoning"),
        "pathogen": "Amanita muscaria",
        "notes": (f"[{STAMP}: FDA notice read today. Company Announcement "
                  f"Date and FDA Publish Date both December 03, 2026. The "
                  f"notice reads \"Raw Shrooms is recalling all Raw Shrooms "
                  f"Rest Blend Gummies because they contain Amanita "
                  f"muscaria\" and names muscimol, ibotenic acid and "
                  f"muscarine. Date and Pathogen were empty and the offline "
                  f"enricher found no hazard term in the row's own text; "
                  f"Product and Reason both held the notice HEADLINE. The "
                  f"back label reads \"Manufactured for: The Raw Shrooms, "
                  f"LLC, Stockton, CA 95206\"; the page prints no lot code, "
                  f"UPC, best-by or net weight, so none is written here.] "
                  f"[original product: Raw Shrooms Recalls Rest Blend "
                  f"Gummies Due Possible Health Risk]"),
    },
    ("https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/"
     "hanscomb-marra-inc-dba-san-francisco-herb-company-recalls-yellow-dock-"
     "root-because-possible-health"): {
        "date": "2026-12-11",
        "company": "Hanscomb & Marra, Inc.",
        "brand": "San Francisco Herb Company",
        "product": ("Yellow Dock Root, Item# 396, Lot 180, Net Wt. 16 oz "
                    "(454 g)"),
        "pathogen": "Salmonella",
        "notes": (f"[{STAMP}: FDA notice read today. Company Announcement "
                  f"Date and FDA Publish Date both December 11, 2026; "
                  f"hazard \"Potential to be contaminated with Salmonella\"; "
                  f"226 one-pound packages; Rumex crispus, origin India. "
                  f"Product held the notice HEADLINE and Date and Pathogen "
                  f"were empty. NOT a duplicate of the published FDA Yellow "
                  f"Dock Root row of 2026-11-17, which is Larbi Inc. / Herb "
                  f"to Body on its own FDA permalink.]"),
    },
    ("https://www.ages.at/mensch/produktwarnungen-produktrueckrufe/produkt/"
     "farmers-country-rosinen-500-g"): {
        "date": "2026-08-28",
        "company": "Glatz International GmbH",
        "brand": "Farmer's Country",
        "product": ("Raisins (Farmer's Country), 500 g, lot L212-26, best "
                    "before 06/2027"),
        "pathogen": "Ochratoxin A",
        "notes": (f"[{STAMP}: AGES product page read today. Recall date "
                  f"28.08.2026; Hersteller Glatz International GmbH; placed "
                  f"on the market by MPREIS and sold in Austria and Italy; "
                  f"\"in einer Analyse ein erhöhter Ochratoxin A Gehalt "
                  f"festgestellt\", above the permitted maximum. Company "
                  f"held the agency's own page section heading "
                  f"\"Produktwarnungen & Produktrückrufe\", Product held the "
                  f"bare string \"AGES\" and Date was empty; the "
                  f"manufacturer was already in this row's own Notes.]"),
    },
}

#: Weekly_Rejected Region repair. {Product fragment: (old, new, note)}
REGION_FIXES = [
    ("Alberta, British Columbia, Manitoba, Saskatchewan", "North America",
     f"[{STAMP}: Region held a distribution area, not a continent bucket. "
     f"Distribution as the notice prints it: Alberta, British Columbia, "
     f"Manitoba, Saskatchewan. merge_master.apply_label_aliases normalises "
     f"this at the writer from the row's own Country; a row already in the "
     f"workbook needs a repair script.]"),
]


def _key(u):
    from pipeline.merge_master import _normalize_url_for_dedup
    return _normalize_url_for_dedup(str(u or "").strip())


def _append_notes(cell_value, addition):
    from pipeline._notes import append_stamp
    return append_stamp(str(cell_value or ""), addition.strip())


def _clear_stamps(text: str) -> str:
    out = str(text or "")
    for stale in ("[needs cleanup: Reason not in English]",
                  "[needs cleanup: Product not in English]",
                  "[needs cleanup: Company/Brand not in English]"):
        out = out.replace(stale, "")
    # A stamp truncated by an earlier writer still reads as live to the
    # `\[needs cleanup:` scan, so cut from the marker to the end of its
    # bracket or, where there is none, to the end of the fragment.
    import re
    marker = "[needs " + "cleanup:"          # not written as one literal:
    #                                          a stamp-shaped string in this
    #                                          file reads as a live stamp to
    #                                          every scanner that greps it.
    out = re.sub(re.escape(marker) + r"[^\]]*(\]|$)", "", out)
    return re.sub(r"\s{2,}", " ", out).strip()


def main() -> int:
    if not XLSX.exists():
        raise SystemExit(f"workbook not found: {XLSX}")

    wb = openpyxl.load_workbook(XLSX)
    rec = wb["Recalls"]
    hdr = [c.value for c in rec[1]]
    ci = {str(c): i + 1 for i, c in enumerate(hdr)}
    arch = wb["Rejected"]
    ah = [c.value for c in arch[1]]

    missing = []

    # ── 3. translations and field repairs on published rows ───────────────
    done = 0
    for url, fix in TRANSLATIONS.items():
        k = _key(url)
        hit = False
        for row in range(2, rec.max_row + 1):
            if _key(rec.cell(row, ci["URL"]).value) != k:
                continue
            hit = True
            if STAMP in str(rec.cell(row, ci["Notes"]).value or ""):
                print(f"  Recalls:{row}: already repaired, skipped")
                continue
            for field, col in (("company", "Company"), ("brand", "Brand"),
                               ("product", "Product"), ("reason", "Reason")):
                if field in fix and col in ci:
                    rec.cell(row, ci[col]).value = fix[field]
            cleaned = _clear_stamps(rec.cell(row, ci["Notes"]).value)
            rec.cell(row, ci["Notes"]).value = _append_notes(cleaned,
                                                             fix["notes"])
            if "LastUpdated" in ci:
                rec.cell(row, ci["LastUpdated"]).value = TODAY
            done += 1
            print(f"  Recalls:{row}: repaired ({url[-28:]})")
        if not hit:
            missing.append(f"TRANSLATIONS target not in Recalls: {url}")

    # ── 1+2. removals from Recalls and its Weekly_Review copy ─────────────
    removed = 0
    for url, reason in REMOVALS.items():
        k = _key(url)
        seen = False
        for sheet in ("Recalls", "Weekly_Review"):
            if sheet not in wb.sheetnames:
                continue
            sh = wb[sheet]
            sh_hdr = [c.value for c in sh[1]]
            if "URL" not in sh_hdr:
                continue
            ucol = sh_hdr.index("URL") + 1
            for r in range(sh.max_row, 1, -1):
                if _key(sh.cell(r, ucol).value) != k:
                    continue
                src = {h: sh.cell(r, i + 1).value
                       for i, h in enumerate(sh_hdr)}
                if sheet == "Recalls":      # archive the published copy only
                    out = []
                    for h in ah:
                        if h in ("RejectionReason", "RejectReason"):
                            out.append(reason)
                        elif h == "RejectedBy":
                            out.append(STAMP)
                        elif h in ("RejectedAt", "Week_Added"):
                            out.append(TODAY)
                        elif h == "Status":
                            out.append("rejected")
                        elif h == "Reviewed":
                            out.append("Y")
                        elif h == "Notes":
                            out.append(_append_notes(
                                src.get("Notes", ""),
                                REMOVAL_NOTES.get(url, "")))
                        else:
                            out.append(src.get(h, ""))
                    arch.append(out)
                    seen = True
                sh.delete_rows(r, 1)
                removed += 1
                print(f"  {sheet}:{r}: removed ({url[:58]}…)")
        if not seen:
            missing.append(f"REMOVALS target not published: {url}")

    # ── 2. stamp the archive rows so neither removal returns ──────────────
    upheld = 0
    for url, note in ARCHIVE_UPHELD.items():
        k = _key(url)
        for name in ("Rejected", "Weekly_Rejected"):
            if name not in wb.sheetnames:
                continue
            a = wb[name]
            h = [c.value for c in a[1]]
            if "URL" not in h or "Notes" not in h:
                continue
            ucol = h.index("URL") + 1
            ncol = h.index("Notes") + 1
            for r in range(2, a.max_row + 1):
                if _key(a.cell(r, ucol).value) != k:
                    continue
                cur = str(a.cell(r, ncol).value or "")
                if f"UPHELD {STAMP}" in cur:
                    continue
                a.cell(r, ncol).value = note + " " + cur
                upheld += 1
                print(f"  {name}:{r}: archive verdict UPHELD")

    # ── 4+6. Pending rejections ───────────────────────────────────────────
    pend = wb["Pending"]
    ph = [c.value for c in pend[1]]
    rejected = 0
    for url, reason in PENDING_REJECTIONS.items():
        k = _key(url)
        for r in range(pend.max_row, 1, -1):
            if _key(pend.cell(r, ph.index("URL") + 1).value) != k:
                continue
            src = {h: pend.cell(r, i + 1).value for i, h in enumerate(ph)}
            out = []
            for h in ah:
                if h in ("RejectionReason", "RejectReason"):
                    out.append(reason)
                elif h == "RejectedBy":
                    out.append(STAMP)
                elif h in ("RejectedAt", "Week_Added"):
                    out.append(TODAY)
                elif h == "Status":
                    out.append("rejected")
                elif h == "Reviewed":
                    out.append("Y")
                elif h == "Region":
                    # Never carry a distribution area into the archive.
                    cur = str(src.get("Region") or "")
                    out.append("North America"
                               if cur and cur not in (
                                   "Africa", "Asia", "Europe",
                                   "North America", "South America",
                                   "Oceania", "Middle East")
                               else cur)
                elif h == "Notes":
                    out.append("REJECTED: " + reason + " || "
                               + str(src.get("Notes") or ""))
                else:
                    out.append(src.get(h, ""))
            arch.append(out)
            pend.delete_rows(r, 1)
            rejected += 1
            print(f"  Pending:{r}: rejected ({url[-30:]})")

    # ── 7. Pending field repairs, before the promoter runs ────────────────
    pf = 0
    ph2 = [c.value for c in pend[1]]
    pci = {str(c): i + 1 for i, c in enumerate(ph2)}
    for url, fix in PENDING_FIELD_FIXES.items():
        k = _key(url)
        hit = False
        for row in range(2, pend.max_row + 1):
            if _key(pend.cell(row, pci["URL"]).value) != k:
                continue
            hit = True
            if STAMP in str(pend.cell(row, pci["Notes"]).value or ""):
                continue
            for field, col in (("date", "Date"), ("company", "Company"),
                               ("brand", "Brand"), ("product", "Product"),
                               ("reason", "Reason"),
                               ("pathogen", "Pathogen")):
                if field in fix and col in pci:
                    pend.cell(row, pci[col]).value = fix[field]
            cleaned = _clear_stamps(pend.cell(row, pci["Notes"]).value)
            pend.cell(row, pci["Notes"]).value = _append_notes(cleaned,
                                                               fix["notes"])
            pf += 1
            print(f"  Pending:{row}: fields repaired ({url[-28:]})")
        if not hit:
            missing.append(f"PENDING_FIELD_FIXES target not in Pending: {url}")

    # ── 5. Region repairs in the archives ─────────────────────────────────
    regions = 0
    for name in ("Weekly_Rejected", "Rejected", "Weekly_Review", "Recalls",
                 "Pending"):
        if name not in wb.sheetnames:
            continue
        a = wb[name]
        h = [c.value for c in a[1]]
        if "Region" not in h or "Notes" not in h:
            continue
        rcol = h.index("Region") + 1
        ncol = h.index("Notes") + 1
        for r in range(2, a.max_row + 1):
            cur = str(a.cell(r, rcol).value or "")
            for old, new, note in REGION_FIXES:
                if cur != old:
                    continue
                a.cell(r, rcol).value = new
                a.cell(r, ncol).value = _append_notes(
                    a.cell(r, ncol).value, note)
                regions += 1
                print(f"  {name}:{r}: Region {old!r} -> {new!r}")

    wb.save(XLSX)
    wb.close()

    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: "
          f"{mirror_json_from_xlsx(XLSX, JSON_MIRROR)} rows")
    print(f"TRANSLATED={done} ROWS_REMOVED={removed} ARCHIVE_UPHELD={upheld} "
          f"PENDING_REJECTED={rejected} PENDING_FIELDS_FIXED={pf} "
          f"REGIONS_FIXED={regions}")
    for m in missing:
        print(f"  !! {m}")
    if missing:
        return 1
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
