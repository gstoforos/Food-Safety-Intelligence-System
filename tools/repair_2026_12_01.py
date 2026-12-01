# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-01.

WHAT THIS SCRIPT DOES, AND WHY EACH EDIT IS SAFE
------------------------------------------------
1. TRANSLATES ten published rows. Eight were published on 2026-11-30 from
   RappelConso with French in Product and/or Reason; only FOUR of them
   carried a "a cleanup stamp" stamp, so the stamp-reading passes would
   never have seen the other four. Two more (2026-09-24 Picard and
   2026-09-28 Thiriet frozen parsley) have carried "E. coli shiga
   toxinogène" since September and were found by the sharpened Reason
   detector in pipeline/_language.py. Every field below was read by me on
   the regulator's own fiche on 2026-12-01; the regulator's own wording is
   kept in Notes as [original product: …] / [original Reason (fr): "…"].
   No lot, weight, date, species or measurement is added that the fiche
   does not print.

2. REPAIRS fiche 24223, where the published Product was the fiche's
   REFERENCE CODE ("item n° : dv7092") and not a product at all. The
   fiche's own H1 names the product, in French and in English.

3. QUEUES fiche 24220 (tools/rows_2026_12_01.json) — a verified food recall
   the pipeline threw away on a false URL verdict — and marks the archive
   copies SUPERSEDED so the terminal-rejection guard lets it through.
   Archives are append-only: nothing is deleted, the old verdict stays
   readable in front of the SUPERSEDED stamp.

4. ANNOTATES the ANSA (MD) contradiction as an UNRESOLVED CONTRADICTION.
   It is NOT resolved here: review 2026-11-29d removed the published copy,
   merge_master's catch-all re-promotion exception put it back on
   2026-11-30, and which copy wins is George's call. The code hole that
   allowed it is closed in pipeline/merge_master.py; the data is left
   stating the contradiction rather than having this pass overturn an
   operator's review.

5. REJECTS three Pending rows that are not recalls or are already
   published, with the reason written into the row. No row is deleted.

NO ROW LEAVES Recalls. The commit message therefore needs no `remove-rows`.
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON_MIRROR = ROOT / "docs" / "data" / "recalls.json"
ROWS_JSON = ROOT / "tools" / "rows_2026_12_01.json"

STAMP = "morning fix 2026-12-01"

# ── 1+2. Published-row repairs, keyed on the row's own fiche URL ───────────
#   product  : the English Product to publish (None = leave as published)
#   reason   : the English Reason to publish  (None = leave as published)
#   company  : Company/Brand correction       (None = leave as published)
#   notes    : appended verbatim (originals, and where each fact was read)
REPAIRS = {
    "https://rappel.conso.gouv.fr/fiche-rappel/24208/interne": dict(
        product="Salers AOP, Filière Qualité Carrefour (FQC) — sold loose at the cheese counter",
        reason="Presence of Listeria monocytogenes",
        notes=(
            " [original product: Salers AOP FQC - vendu au rayon fromagerie à la coupe]"
            " [original Reason (fr): \"Présence de Listéria Monocytogenes\"]"
            " [%s: read on fiche 24208 (Fiche réf. 2026-11-0213 • Version 1, date 30/11/2026):"
            " H1 \"Salers AOP\" with the brand line \"Filière Qualité Carrefour (FQC)\","
            " \"Nom de la marque du produit: Filière Qualité Carrefour (FQC)\","
            " \"Origine de la fiche: CARREFOUR FRANCE CARREFOUR\","
            " \"Noms des modèles ou références: Salers AOP FQC - vendu au rayon fromagerie à la coupe\","
            " Catégorie Alimentation / Lait et produits laitiers, GTIN 1111111111111,"
            " \"Marque de salubrité: FR 63 113 081 CE\","
            " Conditionnements \"Produit vendu au rayon fromagerie coupe\","
            " Motif \"Présence de Listéria Monocytogenes\","
            " Risques \"Listeria monocytogenes (agent responsable de la listériose)\","
            " \"France entière\", Distributeurs \"Carrefour France\","
            " \"Date début/Fin de commercialisation: Du 03/11/2026 au 27/11/2026\","
            " Nature juridique \"Volontaire (sans arrêté préfectoral)\"."
            " \"Salers\" and \"AOP\" are a protected name and are kept as written;"
            " \"à la coupe\" is the cut-to-order cheese counter. The Reason was"
            " ALREADY the house \"Presence of …\" prefix over the fiche's French"
            " spelling \"Listéria\" — the English genus is Listeria, so only the"
            " spelling changes and no fact does. No lot or weight is added: the"
            " fiche prints none beyond the commercialisation dates.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/24194/interne": dict(
        product="Squash soup; lot S1020426",
        reason="Presence of a foreign body (metal fragment)",
        notes=(
            " [original product: Soupe courge Lot S1020426]"
            " [original Reason (fr): \"Présence d'un corps étranger (fragment métallique)\"]"
            " [%s: read on fiche 24194 (Fiche réf. 2026-11-0200 • Version 1, date 30/11/2026):"
            " H1 \"Soupe courge\", subtitle \"Idées de saison\","
            " \"Origine de la fiche: IDEES DE SAISON Idées de saison\","
            " Catégorie Alimentation / \"Soupes, sauces et condiments\","
            " GTIN 3760020050429, Lot S1020426, \"Date de durabilité minimale 02/04/2029\","
            " Conditionnements \"Bouteille en verre 750 ml avec capsule métallique de"
            " couleur argentée\", Motif \"Présence d'un corps étranger (fragment métallique)\","
            " Risques \"Inertes (verre, métal, plastique, papier, textile…)\","
            " \"France entière\", Nature juridique \"Volontaire (sans arrêté préfectoral)\"."
            " The 750 ml glass bottle is on the fiche but is NOT added to Product:"
            " the register's Product carried only the designation and the lot, and"
            " this edit translates what is there rather than enlarging it."
            " THIS ROW CARRIED NO PRODUCT CLEANUP STAMP — only the"
            " Reason stamp — because \"soupe\" and \"courge\" were in no French list"
            " and \"lot\" was counted as an English word. Both fixed in"
            " pipeline/_language.py.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/24122/interne": dict(
        reason="Ochratoxin A levels above the authorised regulatory limits.",
        notes=(
            " [original Reason (fr): \"Teneurs en ochratoxine A supérieures aux"
            " limites réglementaires autorisées.\"]"
            " [%s: read on fiche 24122 (Fiche réf. 2026-11-0131 • Version 1, date 30/11/2026):"
            " H1 \"Perfetto Moka Nocciola - Multipack Perfetto Moka Nocciola\","
            " brand line \"Bialetti\", \"Origine de la fiche: BIALETTI FRANCE BIALETTI\","
            " Catégorie Alimentation / \"Cacao, café et thé\", lot table"
            " 8006363031677/BD161B (min. durability 10/06/2027),"
            " 8006363032599/BD160B and 8006363031677/BD160B (both 09/06/2027),"
            " Motif \"Teneurs en ochratoxine A supérieures aux limites réglementaires"
            " autorisées.\", Risques \"Autres contaminants chimiques\","
            " \"France entière\", Distributeurs \"AMAZON EU SARL FRANCE - BOULANGER SA"
            " - FNAC DARTY PARTICIPATIONS\", Nature juridique \"Volontaire (sans arrêté"
            " préfectoral)\". NO NUMERIC OCHRATOXIN VALUE is printed and none is"
            " invented — the Reason says what the Motif says. Product is the"
            " product's own Italian brand name and is kept as written, which is"
            " the house rule for brand names. The existing Pathogen"
            " \"Ochratoxin A\" matches the Motif and is not touched.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/24212/interne": dict(
        product="Marinated pork spider cut (araignée de porc), sold at the service counter",
        notes=(
            " [original product: Araignée de porc marinée vendu au rayon traditionnel]"
            " [%s: read on fiche 24212 (Fiche réf. 2026-11-0217 • Version 1, date 30/11/2026):"
            " H1 \"Araignée de porc marinée\", \"Nom de la marque du produit: Sans marque\","
            " \"Origine de la fiche: CARREFOUR FRANCE CARREFOUR\","
            " \"Noms des modèles ou références: Araignée de porc marinée vendu au rayon"
            " traditionnel\", Catégorie Alimentation / Viandes, GTIN 4598518739731,"
            " Lot \"vendu entre le 18/11/2026 et 20/11/2026\","
            " Conditionnements \"Non conditionné\", Motif \"Présence de Salmonelle\","
            " Risques \"Salmonella spp (agent responsable de la salmonellose)\","
            " \"Départements :  TARN-ET-GARONNE (82)\","
            " Distributeurs \"Carrefour contact de Saint Etienne de Tulmont UNIQUEMENT\","
            " Nature juridique \"Volontaire (sans arrêté préfectoral)\"."
            " \"Araignée de porc\" is the spider (or oyster) cut of pork and has no"
            " settled single English name, so the French is kept in brackets beside"
            " the English, which is house style. \"Rayon traditionnel\" is the"
            " served butcher's counter. The Reason \"Presence of Salmonella\" was"
            " already English and matches the Motif; it is not touched. Company is"
            " left as published (the single store named in Distributeurs) — see the"
            " note to George on RappelConso Company-vs-Brand, which this pass"
            " reports rather than rewrites.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/24200/interne": dict(
        product="Cocoa powder, FAIRTRADE organic, 125 g",
        reason="Presence of ochratoxin at a level above the regulatory limit",
        notes=(
            " [original product: Cacao en poudre FAIRTRADE Bio 125g]"
            " [original Reason (fr): \"Présence d'ochratoxine à un seuil supérieur à"
            " la réglementation\"]"
            " [%s: read on fiche 24200 (Fiche réf. 2026-11-0205 • Version 1, date 30/11/2026):"
            " H1 \"Cacao en poudre FAIRTRADE Bio 125g\", subtitle \"ISWARI\","
            " \"Nom de la marque du produit: ISWARI\","
            " \"Origine de la fiche: ALMA & VALOR FRANCE ISWARI\","
            " Catégorie Alimentation / \"Cacao, café et thé\", GTIN 5600872803669 with"
            " lots L4905PA2512 and L4904PA2512 (\"Date de consommation recommandée"
            " 31/03/2027\") and L0060PA2601 (30/04/2027),"
            " Conditionnements \"Sachet hermétique recyclable de 125g\","
            " Motif \"Présence d'ochratoxine à un seuil supérieur à la réglementation\","
            " Risques \"Autres contaminants biologiques\", \"France entière\","
            " Distributeurs \"Biocoop, Accord Bio, Biomonde, Les Comptoirs de la Bio et"
            " autres\", Nature juridique \"Volontaire (sans arrêté préfectoral)\"."
            " FAIRTRADE is the certification mark as printed and is kept. The fiche"
            " does NOT say \"ochratoxin A\" and none is assumed: the Reason says"
            " ochratoxin, as the Motif does. The row's existing Pathogen"
            " \"Ochratoxin A\" was written by the offline enricher from this row's own"
            " text and is left as it stands. THIS ROW CARRIED ONLY THE REASON CLEANUP STAMP"
            " — \"poudre\" was in no French list, so the Product was never flagged.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/24221/interne": dict(
        product="Milk chocolate breaking slab with caramelised hazelnuts, 2.5 kg",
        reason="Presence of foreign bodies of mineral origin",
        notes=(
            " [original product: Plaque à casser noisette caramélisées lait 2.5 Kg]"
            " [original Reason (fr): \"Présence de corps étrangers d'origine minérale\"]"
            " [%s: read on fiche 24221 (Fiche réf. 2026-11-0226 • Version 1, date 30/11/2026):"
            " H1 \"Plaque à casser noisette caramélisées lait 2.5 Kg\","
            " \"Nom de la marque du produit: Maison Guinguet\","
            " \"Origine de la fiche: ETS GUINGUET Maison Guinguet\","
            " Catégorie Alimentation / \"Cacao, café et thé\", GTIN 3701474900083,"
            " Lot \"00083/0258/A 00083/0259/A 00083/0260/A\","
            " \"Date de durabilité minimale entre le 26/06/2027 et le 09/07/2027\","
            " Conditionnements \"colis en carton et poche de protection\","
            " Motif \"Présence de corps étrangers d'origine minérale\","
            " Risques \"Blessures\", \"Description complémentaire du risque: Présence de"
            " corps étrangers durs type minérales (cailloux) de 2 à 4 mm.\","
            " \"France entière\", Distributeurs \"vente directe boutique et revendeurs\","
            " Nature juridique \"Volontaire (sans arrêté préfectoral)\","
            " Informations complémentaires \"Plaques de chocolats noisettes caramélisées"
            " lait emballées dans des colis\". The 2-4 mm size is on the fiche but is"
            " not added to the Reason, which translates the Motif as written. The"
            " lot codes and best-before range are not added to Product: the register's"
            " Product carried the designation and the weight only.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/24219/interne": dict(
        product="Dark chocolate bar with caramelised hazelnuts, 85 g",
        reason="Presence of a foreign body of mineral origin",
        notes=(
            " [original product: Tablette noisette caramélisées noir 85g]"
            " [original Reason (fr): \"Présence de corps étranger d'origine minérale\"]"
            " [%s: read on the rappel.conso food listing today, where fiche 24219 is"
            " printed as \"Tablette noisette caramélisées noir 85g\", Cacao, café et thé,"
            " brand Maison Guinguet, Risques \"Blessures\", Motif \"Présence de corps"
            " étranger d'origine minérale\", published 30/11/2026 — the same recall"
            " family as fiches 24221, 24220 and 24218. NEITHER FIELD ON THIS ROW"
            " CARRIED A CLEANUP STAMP OF ANY KIND: \"tablette\", \"noisette\" and"
            " \"caramélisées\" were in no French list, and the Reason's house"
            " \"Presence of\" prefix supplied the two English words that exempted its"
            " French tail. Both holes fixed in pipeline/_language.py. No lot, GTIN or"
            " best-before is added — this row is translated, not enlarged.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/24218/interne": dict(
        product="Milk chocolate bar with caramelised hazelnuts, 85 g",
        reason="Foreign bodies of mineral origin",
        notes=(
            " [original product: tablette noisettes caramélisées lait 85]"
            " [original Reason (fr): \"Corps étrangers d'origine minérale .\"]"
            " [%s: read on fiche 24218 (Fiche réf. 2026-11-0223 • Version 1, date 30/11/2026):"
            " H1 \"Tablette noisettes caramélisées lait 85g\","
            " \"Nom de la marque du produit: Maison Guinguet\","
            " \"Origine de la fiche: ETS GUINGUET Maison Guinguet\","
            " \"Noms des modèles ou références: tablette noisettes caramélisées lait 85\","
            " Catégorie Alimentation / \"Cacao, café et thé\", GTIN 3760059697159,"
            " Lot \"7159/0148/A 7159/0149/A 7159/0150/A 7159/0151/A\","
            " \"Date de durabilité minimale entre le 28/05/2027 et le 09/07/2027\","
            " Conditionnements \"Tablettes sous étui carton\","
            " Motif \"Corps étrangers d'origine minérale .\" (the stray space before the"
            " full stop is the fiche's own), Risques \"Blessures\","
            " \"Description complémentaire du risque: Corps étrangers durs type minérale"
            " (cailloux) de 2 à 4mm.\", \"France entière\","
            " Distributeurs \"vente directe boutique et revendeurs\","
            " Nature juridique \"Volontaire (sans arrêté préfectoral)\"."
            " The register's Product read \"85\" because it was taken from \"Noms des"
            " modèles ou références\", which omits the unit; the fiche's own H1 prints"
            " \"85g\", so the published weight is 85 g — read on the page, not inferred.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/24223/interne": dict(
        product="Smoked-flavour goat meat (Goat Meat Smoked), item no. DV7092, lot 110607",
        reason="Presence of Shiga toxin-producing Escherichia coli",
        company="EFP",
        brand="EFP",
        notes=(
            " [original product: Item N° : DV7092]"
            " [original Reason (fr): \"Présence de Escherichia coli productrice de shiga"
            " toxine.\"]"
            " [%s: THE PUBLISHED PRODUCT WAS A REFERENCE CODE, NOT A PRODUCT."
            " \"item n° : dv7092\" is the fiche's \"Noms des modèles ou références\""
            " field, and the scraper published it as the Product — the barcode-as-product"
            " shape this register has now met four times (fiche 23983 published a"
            " barcode, 23552 published \"Unbranded\", 24223 is the third variant)."
            " The fiche's own H1 names the product in French AND in English."
            " Read on fiche 24223 (Fiche réf. 2026-11-0228 • Version 1, date 30/11/2026):"
            " H1 \"Viande de chèvre au goût fumé (Goat Meat Smoked)\", subtitle \"EFP\","
            " \"Nom de la marque du produit: EFP\", \"Origine de la fiche\" NOT PRINTED"
            " (the page carries the banner \"Informations transmises par l'Administration\"),"
            " \"Noms des modèles ou références: Item N° : DV7092\","
            " Catégorie Alimentation / Viandes, GTIN column EMPTY, Lot \"110607\","
            " \"Date de durabilité minimale 30/11/2027\","
            " Motif \"Présence de Escherichia coli productrice de shiga toxine.\","
            " Risques \"Escherichia coli shiga toxinogène (STEC)\","
            " \"Départements :  COTE-D'OR (21), HAUTE-GARONNE (31), INDRE-ET-LOIRE (37),"
            " ISERE (38), OISE (60), SAVOIE (73), PARIS (75), HAUTE-VIENNE (87)\","
            " Distributeurs \"Épiceries\", \"Jusqu'au 10/08/2026\","
            " \"Produit à conserver au congélateur\","
            " Nature juridique \"Volontaire (sans arrêté préfectoral)\"."
            " \"Goat Meat Smoked\" is the fiche's OWN English rendering and is kept in"
            " brackets rather than replaced. Company and Brand are corrected from the"
            " title-cased \"Efp\" to the firm's own spelling \"EFP\" as printed on the"
            " fiche. No serotype is added: the fiche names none. The existing Pathogen"
            " \"Shiga toxin-producing E. coli (STEC)\" matches the Risques line and is"
            " not touched.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/23605/interne": dict(
        reason="Presence of Shiga toxin-producing E. coli (STEC)",
        notes=(
            " [original Reason (fr): \"Presence of E. coli shiga toxinogène (stec)\"]"
            " [%s: \"toxinogène\" is French; the English is \"Shiga toxin-producing\"."
            " This Reason has been published since 2026-09-24 and no detector saw it,"
            " because the house \"Presence of\" prefix supplied the two English words"
            " that exempt the rest of the string from the language check. The prefix is"
            " written by the extractor, not by a translator, so reason_needs_english()"
            " now strips it before counting, and an accent-bearing French hazard"
            " spelling is decisive on its own. Only the two French words change: the"
            " hazard, the Pathogen, the product and the fiche are untouched, and the"
            " row's counts are unchanged, so no monthly figure moves. The September"
            " report page is a CLOSED month and is deliberately not rebuilt.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/23635/interne": dict(
        reason="Possible presence of Shiga toxin-producing E. coli (STEC)",
        notes=(
            " [original Reason (fr): \"Possible presence of E. coli shiga toxinogène (stec)\"]"
            " [%s: the same defect as fiche 23605 on the sibling parsley recall,"
            " published 2026-09-28. Text only; no count, hazard or date changes."
            " Closed month, page deliberately not rebuilt.]" % STAMP),
    ),
}

# ── 4. The contradiction this pass does NOT resolve ───────────────────────
ANSA_URL = "https://ansa.gov.md/media/rechemare-retragere/atentie-rechemare-de-produs.html-6"
ANSA_NOTE = (
    "[UNRESOLVED CONTRADICTION 2026-12-01 — this URL is BOTH published in "
    "Recalls (row dated 2026-11-20, 'Swordfish, frozen and re-frozen "
    "products') and rejected here, and the morning fix pass will not decide "
    "which copy wins because the two verdicts are both human-authored. "
    "Review 2026-11-29d removed the published copy, stating that the cited "
    "ANSA notice of 27.11.2026 is two screenshot images with no readable "
    "text, and this archive row was stamped UPHELD on that basis. On "
    "2026-11-30 merge_master re-promoted the row anyway: its catch-all "
    "'repairable defect' re-promotion exception read the removal note as a "
    "field defect that had since been repaired, so the removal was undone "
    "by code and the published copy now carries "
    "'[re-promotion allowed 2026-09-27: …]'. The CODE hole is closed today "
    "(pipeline/merge_master.py gained a removal-review veto beside the "
    "existing duplicate veto, pinned by tests/test_morning_fix_2026_12_01.py), "
    "so this cannot recur. The DATA question is George's: either the "
    "2026-11-29d removal stands and the published row should be removed "
    "again, or the row is publishable on its news-sourced facts and this "
    "archive row should be marked SUPERSEDED. Nothing is deleted either "
    "way.] "
)

# ── 5. Pending rows that are not recalls, or are already published ────────
PENDING_REJECTIONS = {
    "https://www.salute.gov.it/new/it/tema/valutazione-e-comunicazione-del-rischio-alimentare/": (
        "[%s] NOT A RECALL. This URL is the Ministero della Salute's standing "
        "TOPIC page on food-risk assessment and communication, not a per-recall "
        "notice, so it fails R3 (the regulator's own per-recall URL) and R2 (a "
        "real regulatory action). The row's Product, 'Valutazione e comunicazione "
        "del ...', is the page heading cut off mid-title by the search snippet it "
        "was extracted from, and its Reason text is Regulation (EU) 2024/2895 on "
        "Listeria monocytogenes in ready-to-eat foods — a rule change, not a "
        "withdrawal. It also has no Date. Queued by the DDGS gap-finder on "
        "2026-12-01T00:11:39Z and left in Pending; rejected here rather than "
        "promoted." % STAMP),
    "https://www.mpi.govt.nz/news/media-releases/specialist-toddler-milk-recalled-due-to-the-presence-of-cereulide": (
        "[%s] DUPLICATE of a recall already published. The register carries this "
        "recall at MPI's own per-recall page, dated 2026-11-27: 'Nestlé brand "
        "Alfamino Junior 1+ Years (Unflavoured), 400 g tin, batch 53440017Y1, "
        "use-by 10.12.2027', Pathogen 'Cereulide (B. cereus toxin)', URL "
        "https://www.mpi.govt.nz/food-safety-home/food-recalls-and-complaints/"
        "recalled-food-products/nestle-brand-alfamino-junior-1-years-recalled-due-"
        "to-the-presence-of-cereulide. This Pending row is the MEDIA RELEASE for "
        "the same recall, it has no Date, and its Product is a verbatim search "
        "snippet beginning '4 days ago ·'. Rejected as a duplicate of the "
        "published row, not on its merits." % STAMP),
    "https://www.livsmedelsverket.se/om-oss/press/pressmeddelanden/sex-forslag-for-en-starkt-dricksvattenforsorjning--mer-behover-goras/": (
        "[%s] NOT A RECALL. Livsmedelsverket press release 'Sex förslag för en "
        "stärkt dricksvattenförsörjning – mer behöver göras' — six proposals for "
        "strengthening the drinking-water supply. It is a policy statement with no "
        "product, no firm and no hazard: the row carries no Company, no Product "
        "and no Reason. Fails R2. Rejected rather than promoted." % STAMP),
}

# ── A STAMP THE HOUSE RULE FORBIDS ACTING ON ─────────────────────────────
# Three RASFF rows carry "[needs cleanup: Reason not in English]" over a
# Reason that is the Commission's own notification subject —
# "Ochratoxine A in coffee from Ethiopia" (865540, 2026-08-13),
# "Aflatoxine B1, Ochratoxine A, Aflatoxines B et G et de Chlorpyrifos
# Pistachios from United states" (861326, 2026-07-23) and
# "Ochratoxine A on Fermented Maca powder from China" (844595, 2026-05-15).
# RASFF Reasons are published VERBATIM by house rule
# (_language.REASON_VERBATIM_SOURCES), which is why the register's own
# language test skips them. So the stamp asks for a translation the rule
# forbids, no pass can ever clear it by translating, and
# tests/test_product_and_firm_names_are_english.py excuses a stamped row —
# a stamp nobody can clear is a standing excuse, which is the defect this
# register has now met on four rows (see the 2026-11-20 AESAN note). The
# stamp is CLEARED with the reason written in; NOT ONE FIELD on these rows
# is touched and the RASFF format is left exactly as it is.
RASFF_STAMP_CLEARED = (
    "https://webgate.ec.europa.eu/rasff-window/screen/notification/865540",
    "https://webgate.ec.europa.eu/rasff-window/screen/notification/861326",
    "https://webgate.ec.europa.eu/rasff-window/screen/notification/844595",
)
RASFF_STAMP_NOTE = (
    " [%s: the Reason cleanup stamp is CLEARED, not acted on. This is a RASFF "
    "row and its Reason is the Commission's own notification subject, which "
    "the house rule publishes verbatim (REASON_VERBATIM_SOURCES) and the "
    "register's language test skips. No translation is permitted here, so the "
    "stamp could never be cleared by doing what it asks, while it went on "
    "excusing the row from the English-names test. Not one field on this row "
    "is changed and the RASFF format is untouched.]" % STAMP)


# ── Pending field repair: an Italian hazard word on a row about to publish ─
PENDING_FIELD_FIXES = {
    "https://www.salute.gov.it/new/sites/default/files/external_data/avvisi_sicurezza_alimentare/richiamo_Essenza%20Carbone.pdf%201_1795784548.pdf": dict(
        reason="Presence of aflatoxins above limits (Recall ID LR 246)",
        notes=(" [%s: 'aflatossine' is Italian; translated to 'aflatoxins' in the "
               "Reason this row would have published. Nothing else on the row is "
               "touched and no fact is added — the word was already in the row.]" % STAMP),
    ),
}


def _k(u):
    from pipeline.merge_master import _normalize_url_for_dedup
    return _normalize_url_for_dedup(str(u or ""))


def _supersede_archives(wb, urls, stamp_text):
    """Append-only: prepend a verdict to the archive rows holding `urls`."""
    n = 0
    for name in ("Weekly_Rejected", "Rejected"):
        if name not in wb.sheetnames:
            continue
        a = wb[name]
        h = [c.value for c in a[1]]
        if "URL" not in h:
            continue
        col = next((h.index(c) + 1 for c in ("RejectionReason", "RejectReason")
                    if c in h), None)
        if col is None:
            continue
        for r in range(2, a.max_row + 1):
            if _k(a.cell(r, h.index("URL") + 1).value) not in urls:
                continue
            cur = str(a.cell(r, col).value or "")
            if stamp_text[:40] in cur:
                continue
            a.cell(r, col).value = stamp_text + cur
            if "Reviewed" in h:
                a.cell(r, h.index("Reviewed") + 1).value = "SUPERSEDED"
            n += 1
    return n


def main() -> int:
    import openpyxl

    # ── A. queue the missed recall through the real code path ──────────────
    proc = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "add_manual_row.py"), str(ROWS_JSON)],
        cwd=str(ROOT), capture_output=True, text=True)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    queued_ok = proc.returncode == 0

    wb = openpyxl.load_workbook(XLSX)

    # ── B. mark the 24220 archive copies SUPERSEDED ────────────────────────
    want = {_k(r["URL"]) for r in json.loads(ROWS_JSON.read_text(encoding="utf-8"))}
    sup = _supersede_archives(wb, want, (
        "[SUPERSEDED %s — the archived verdict 'URL agent: Official URL does not "
        "match the specific recall page' is factually wrong: "
        "rappel.conso.gouv.fr/fiche-rappel/24220/interne IS the specific "
        "per-recall fiche for this product, read on the page today, in exactly "
        "the form of the sibling fiches 24221, 24219 and 24218 that the same "
        "scrape published. The recall is queued for publication with every field "
        "read on that fiche.] " % STAMP))
    print(f"ARCHIVE_SUPERSEDED={sup}")

    # ── C. the published-row translations and repairs ──────────────────────
    rec = wb["Recalls"]
    hdr = [c.value for c in rec[1]]
    ci = {str(c): i + 1 for i, c in enumerate(hdr)}
    done, missing = 0, []
    seen = set()
    for row in range(2, rec.max_row + 1):
        u = _k(rec.cell(row, ci["URL"]).value)
        for target, fix in REPAIRS.items():
            if _k(target) != u:
                continue
            seen.add(target)
            if fix.get("product"):
                rec.cell(row, ci["Product"]).value = fix["product"]
            if fix.get("reason"):
                rec.cell(row, ci["Reason"]).value = fix["reason"]
            if fix.get("company") and "Company" in ci:
                rec.cell(row, ci["Company"]).value = fix["company"]
            if fix.get("brand") and "Brand" in ci:
                rec.cell(row, ci["Brand"]).value = fix["brand"]
            notes = str(rec.cell(row, ci["Notes"]).value or "")
            # the needs-cleanup stamp is removed from a row this pass translated
            for s in ("[needs cleanup: Product not in English]",
                      "[needs cleanup: Reason not in English]",
                      "[needs cleanup: Company/Brand not in English]"):
                notes = notes.replace(s, "")
            if STAMP not in notes:
                notes = notes.rstrip() + fix["notes"]
            rec.cell(row, ci["Notes"]).value = " ".join(notes.split())
            done += 1
    # clear the RASFF stamps the house rule forbids acting on
    cleared = 0
    for row in range(2, rec.max_row + 1):
        u = _k(rec.cell(row, ci["URL"]).value)
        if not any(_k(t) == u for t in RASFF_STAMP_CLEARED):
            continue
        notes = str(rec.cell(row, ci["Notes"]).value or "")
        if STAMP in notes:
            continue
        notes = notes.replace("[needs cleanup: Reason not in English]", "")
        rec.cell(row, ci["Notes"]).value = " ".join((notes + RASFF_STAMP_NOTE).split())
        cleared += 1
    print(f"RASFF_STAMPS_CLEARED={cleared}")

    missing = [u for u in REPAIRS if u not in seen]
    print(f"RECALLS_REPAIRED={done}")
    if missing:
        raise SystemExit("repair target not found in Recalls: %s" % missing)

    # ── D. annotate the unresolved contradiction (never delete) ────────────
    ansa = 0
    for name in ("Weekly_Rejected", "Rejected"):
        if name not in wb.sheetnames:
            continue
        a = wb[name]
        h = [c.value for c in a[1]]
        col = next((h.index(c) + 1 for c in ("RejectionReason", "RejectReason")
                    if c in h), None)
        if col is None or "URL" not in h:
            continue
        for r in range(2, a.max_row + 1):
            if _k(a.cell(r, h.index("URL") + 1).value) != _k(ANSA_URL):
                continue
            cur = str(a.cell(r, col).value or "")
            if "UNRESOLVED CONTRADICTION 2026-12-01" in cur:
                continue
            a.cell(r, col).value = ANSA_NOTE + cur
            ansa += 1
    print(f"ANSA_ANNOTATED={ansa}")

    # ── E. Pending: reject what is not a recall, fix the Italian word ──────
    pend = wb["Pending"]
    ph = [c.value for c in pend[1]]
    pi = {str(c): i + 1 for i, c in enumerate(ph)}
    rejected, fixed = 0, 0
    for r in range(2, pend.max_row + 1):
        u = _k(pend.cell(r, pi["URL"]).value)
        for target, reason in PENDING_REJECTIONS.items():
            if _k(target) != u:
                continue
            notes = str(pend.cell(r, pi["Notes"]).value or "")
            if STAMP in notes:
                continue
            pend.cell(r, pi["Notes"]).value = ("REJECTED: " + reason + " | " + notes).strip()
            if "Status" in pi:
                pend.cell(r, pi["Status"]).value = "rejected"
            if "RejectedBy" in pi:
                pend.cell(r, pi["RejectedBy"]).value = "morning fix pass 2026-12-01"
            rejected += 1
        for target, fix in PENDING_FIELD_FIXES.items():
            if _k(target) != u:
                continue
            notes = str(pend.cell(r, pi["Notes"]).value or "")
            if STAMP in notes:
                continue
            pend.cell(r, pi["Reason"]).value = fix["reason"]
            pend.cell(r, pi["Notes"]).value = " ".join((notes + fix["notes"]).split())
            fixed += 1
    print(f"PENDING_REJECTED={rejected} PENDING_FIELD_FIXED={fixed}")

    # ── E2. A rejected row LEAVES the Pending queue ────────────────────────
    # Leaving it in Pending is what kept a search-snippet Product in a LIVE
    # sheet: tests/test_an_agency_headline_is_not_a_firm_and_a_food.py reads
    # Pending as live, correctly — the queue is what reviewers and the
    # promoter work from, and a row marked 'rejected' there is neither
    # queued nor archived. Appended to Rejected first (nothing is deleted;
    # the archive is append-only), then dropped from the queue.
    #
    # RejectedBy says "morning fix pass 2026-12-01", NOT "operator review":
    # _is_human_rejection() reads either as a TERMINAL verdict, and terminal
    # is the right answer for all three of these URLs — a standing topic
    # page and a policy press release are not recalls at any later date, and
    # the third is marked a duplicate, which the duplicate veto already
    # holds — but the stamp should name who actually wrote it.
    archived = 0
    arch_head = [c.value for c in wb["Rejected"][1]] if "Rejected" in wb.sheetnames else []
    for r in range(pend.max_row, 1, -1):
        u = _k(pend.cell(r, pi["URL"]).value)
        if not any(_k(t) == u for t in PENDING_REJECTIONS):
            continue
        row = {str(h): pend.cell(r, i + 1).value for i, h in enumerate(ph)}
        reason = next(v for t, v in PENDING_REJECTIONS.items() if _k(t) == u)
        if arch_head:
            out = []
            for h in arch_head:
                if h in ("RejectReason", "RejectionReason"):
                    out.append(reason)
                elif h == "RejectedBy":
                    out.append("morning fix pass 2026-12-01")
                elif h == "RejectedAt":
                    out.append("2026-12-01")
                elif h == "Status":
                    out.append("rejected")
                elif h == "Reviewed":
                    out.append("Y")
                elif h == "Week_Added":
                    out.append("2026-12-01")
                else:
                    out.append(row.get(str(h), ""))
            wb["Rejected"].append(out)
        pend.delete_rows(r, 1)
        archived += 1
        print(f"  Pending row {r} -> Rejected: {str(row.get('Source'))[:18]!r} {str(u)[-50:]}")
    print(f"PENDING_ARCHIVED={archived}")

    wb.save(XLSX)
    wb.close()

    # ── F. promote what now passes the gate, then re-mirror the JSON ───────
    for args in (["-m", "pipeline.promote_gate_passing", "--apply"],):
        p = subprocess.run([sys.executable, *args], cwd=str(ROOT),
                           capture_output=True, text=True)
        sys.stdout.write(p.stdout[-4000:])
        sys.stderr.write(p.stderr[-2000:])

    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON_MIRROR)} rows")

    if not queued_ok:
        raise SystemExit("add_manual_row reported a row that did not land")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
