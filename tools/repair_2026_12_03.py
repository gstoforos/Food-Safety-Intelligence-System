# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-03.

The full suite was RED on main this morning: 9 failures, every one of them
a data defect, and `tools/rebase_and_verify.py` refuses to zip anything
while the suite fails. All nine are cleared here.

WHAT THIS SCRIPT DOES, AND WHY EACH EDIT IS SAFE
------------------------------------------------
1. TRANSLATES four published RappelConso rows (fiches 24247, 24236, 24226,
   24196), all of them in the OPEN week W49. Every field was read on the
   regulator's own fiche today and the French is kept in Notes as
   [original product: ...] / [original Reason (fr): "..."]. No lot, weight,
   date or measurement is added that the fiche does not print. The four
   cleanup stamps are cleared because the work they ask for is done.

2. REMOVES Recalls[119] — AGES (AT), 2026-11-21, Parmentine, Product
   "Fried potatoes", Pathogen "Glycoalkaloids exceeding limit", Tier 2,
   URL .../produktwarnungen-produktrueckrufe/kontakte-faq.

   Three separate defects on one published row, all verified today:
     a. The URL is AGES's "Produktwarnungen & Produktrückrufe - Kontakte &
        FAQ" page. Read today: its own meta description is "Hier finden Sie
        wichtige Kontakte sowie Fragen & Antworten zu den AGES
        Produktwarnungen". It is a help page, identical for every warning,
        so it fails R3.
     b. AGES does not appear to have published this recall at all. The
        produktwarnung.eu article the row was discovered from
        (/2026/11/21/rueckruf-glykoalkaloide-in-parmentine-festkochenden-
        speisekartoffeln-via-kaufland/39487, read today) carries NO ages.at
        link, names Kaufland Warenhandel GmbH as the retailer and a French
        supplier, and the AGES listing read today shows no such entry. So
        Source "AGES (AT)" and Country "Austria" are not established.
     c. It is a DUPLICATE. The same recall is already published correctly as
        Recalls[104] — Source BVL (DE), Parmentine, URL
        lebensmittelwarnung.de/.../261121_22_BW_Kartoffeln.html. That notice
        was read today: "Parmentine Speisekartoffeln rot festkochend,1,5
        Kilogramm", Losnummer 26128774, Packdatum 4205 AF, GTIN
        3360190017842, GGN 4050373936563, "Grund der Meldung:
        Gesundheitsschädliche Substanz", "In den Kartoffeln wurden erhöhte
        Gehalte an Glykoalkaloiden nachgewiesen", "Meldungserstellung durch:
        Baden-Württemberg", "Vertrieb über: Bundesweit über Kaufland".
     And the published Product was wrong: "Speisekartoffeln festkochend" is
     firm-cooking TABLE potatoes, not "Fried potatoes".

   The row cannot be repaired in place: its only honest URL is Recalls[104]'s,
   which would make two rows on one URL. It is archived with that verdict.

3. REMOVES Recalls[170] — Ministero della Salute (IT), 2026-11-18, POGGINO
   SALUMI S.R.L., "Cured Sausage", Pathogen "Salmonella absent", Tier 1.

   The cited document is REVOCADIRICHIAMO_1796052800.pdf — "REVOCA DI
   RICHIAMO", the REVOCATION of a recall. The row's own Reason says so:
   "Revoked recall after official sampling by the competent authority with
   favorable result: Salmonella absent in all sampled units". A revocation
   is the withdrawal of a regulatory action, not one: R2 fails. "Salmonella
   absent" is not a pathogen, and as a published Pathogen value it feeds the
   register's pathogen counts and the alert vocabulary with the negation of
   a finding.
   salute.gov.it serves this session a Gcore browser-validation challenge,
   so the PDF itself could not be read; nothing here rests on it — the
   verdict is taken from the row's OWN URL and its OWN Reason.
   The original Poggino recall was never published: it exists only as
   news-discovered rows with no official URL in Rejected and
   Weekly_Rejected. Those are annotated, not revived, because they still
   have no regulator URL.

4. REJECTS Pending[6] — the Ministero della Salute TOPIC page
   /new/it/tema/valutazione-e-comunicazione-del-rischio-alimentare/, whose
   Product is the page heading cut mid-title ("Valutazione e comunicazione
   del ...") and whose Reason is Regulation (EU) 2024/2895, a rule change.
   The 2026-12-01 pass rejected this exact URL; the DDGS gap finder queued
   it again at 2026-12-02T00:11:41Z. The URL itself is refused from today in
   pipeline/_url_filters.py and its three private mirrors, so the rejection
   no longer has to be repeated nightly.

5. ANNOTATES the two archive rows that share a URL with a published recall
   and say nothing about which copy wins (FSIS biscuits alert, GIS ground
   coffee). The third such row, Weekly_Rejected[494], shares the AGES FAQ
   URL with Recalls[119]; removing that published row resolves it, so it is
   annotated with what happened rather than marked SUPERSEDED, which would
   be false — nothing of it is published.

6. CORRECTS three BVL (DE) dates that are later than the publication date in
   the row's OWN lebensmittelwarnung.de URL path, which is the notice's own
   first-publication date (read on the 261121 notice today: "Datum der
   ersten Veröffentlichung 21.11.2026"). report_week is recomputed with
   pipeline.merge_master.compute_report_week, not by hand. Only Recalls[104]
   changes week (W48 -> W47); the other two stay inside their week.

7. ANNOTATES Recalls[7] WITHOUT changing a field: the FSIS "meat and poultry
   products containing biscuits" alert carries Date 2026-12-01, while its
   own Reason gives "Recall ID PHA-11142026" and the Weekly_Rejected row on
   the SAME URL quotes "WASHINGTON, Nov. 14, 2026". fsis.usda.gov is
   unreachable from this session, so the authority page could not be read,
   and correcting the date would move the row into November and week 46 —
   a closed month whose report is published and emailed. That is George's
   call, recorded on the row.

ROWS LEAVE Recalls, so the commit message carries `remove-rows`.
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
TODAY = "2026-12-03"
STAMP = "morning fix 2026-12-03"


# ── 1. Translations, keyed on the row's own fiche URL ─────────────────────
_CHARLIN_PRODUCT = (
    "Spreadable pot, 185 g; lentils cooked in duck fat with lardons, 370 g pot; "
    "chickpeas cooked Provençal style, 400 g pot; chickpeas cooked in colombo "
    "sauce, 400 g pot — all lots"
)
_CHARLIN_REASON = (
    "Appertisation or pasteurisation by the establishment \"Délices de Sologne\", "
    "represented by Mr Nicolas Valleye, does not comply with the regulations in "
    "force."
)
_CHARLIN_ORIG = (
    " [original product: tartinable; lentilles cuisinées à la graisse de canard "
    "et lardons; pois chiches cuisinés à la provençale; pois chiches cuisinées "
    "sauce colombo]"
    " [original Reason (fr): \"L'appertisation ou la pasteurisation par "
    "l'établissement \"Délices de Sologne\" représenté par Mr Nicolas VALLEYE est "
    "non conforment à la réglementation en vigueur.\"]"
)

REPAIRS = {
    "https://rappel.conso.gouv.fr/fiche-rappel/24247/interne": dict(
        product=_CHARLIN_PRODUCT,
        reason=_CHARLIN_REASON,
        notes=(_CHARLIN_ORIG +
               " [%s: read on fiche 24247 (Fiche réf. 2026-12-0020 • Version 1, "
               "date 02/12/2026): H1 \"Tartinables, lentilles et pois chiches "
               "cuisinés\", brand \"La Ferme de Charlin\", \"Origine de la fiche : "
               "HALLOUIN La Ferme de Charlin\", Conditionnements \"Tartinable pot "
               "de 185 g Lentilles cuisinées pot de 370 g Pois chiches cuisinées "
               "pot de 400 g\", lot \"Tous les lots\", GTIN 3770017360356 / "
               "3770017360387 / 3770017360370 / 3770017360394, Risques "
               "\"Clostridium botulinum (agent responsable du botulisme)\" and "
               "\"Autres contaminants biologiques\", \"France entière\", "
               "Distributeurs \"Cf listing des points de vente ci joint\", "
               "commercialisation 01/10/2023–17/10/2026, Nature juridique "
               "\"Volontaire (sans arrêté préfectoral)\". The fiche prints "
               "\"pasteurisation\"; the stored Reason had \"pasteurization\". The "
               "fiche's own typo \"non conforment\" is kept in the original above. "
               "\"tartinable\" is a spread; the fiche does not say of what, so "
               "nothing is added. The GTIN table does not map a GTIN to a named "
               "product, so none is asserted. Pathogen, Tier, Date and URL are "
               "untouched; W49 is the open week.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/24236/interne": dict(
        product=_CHARLIN_PRODUCT,
        reason=_CHARLIN_REASON,
        notes=(_CHARLIN_ORIG +
               " [%s: read on fiche 24236 (Fiche réf. 2026-12-0011 • Version 1, "
               "date 02/12/2026). Same product list, motif, risks, zone and "
               "distributors as fiche 24247; the two differ in their fiche "
               "reference and in the GTIN table — 24236 lists one row only, GTIN "
               "\"41049002\" with \"Tous les lots\" and minimum durability "
               "16/07/2029. NEITHER fiche says it extends or replaces the other, "
               "both are Version 1, so this is not treated as a duplicate of "
               "24247 and neither row is removed.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/24226/interne": dict(
        product=("Pizza Maroilles (GTIN 2000001328866) and Pizza Montagnarde "
                 "(GTIN 2000001328941), transparent plastic box, lot 28/11/2026, "
                 "use-by 02/12/2026"),
        reason=("Use of raw materials past their use-by date (DLC), which may "
                "lead to a bacteriological risk."),
        notes=(" [original product: pizza maroilles (200001328866); pizza "
               "montagnarde (2000001328941)]"
               " [original Reason (fr): \"utilisation de matières premières à DLC "
               "dépassée pouvant entraîner un risque bactériologique\"]"
               " [%s: read on fiche 24226 (Fiche réf. 2026-12-0001 • Version 1, "
               "date 01/12/2026): H1 \"PIZZA MAROILLES ET PIZZA MONTAGNARDE\", "
               "brand \"TRAITEUR LECLERC\", \"Origine de la fiche : LAONDIS "
               "E.LECLERC LAON-CHAMBRY\", Conditionnement \"boîte plastique "
               "transparente\", Lot \"28/11/2026\", \"Date limite de consommation "
               "02/12/2026\", Risques \"Bacillus cereus\", \"Départements : AISNE "
               "(02)\", Distributeurs \"CENTRE E.LECLERC LAON CHAMBRY\", "
               "commercialisation 28/11/2026–30/11/2026. The GTIN for Pizza "
               "Maroilles is 2000001328866 on the fiche; the stored Product had "
               "it as \"200001328866\", one digit short. Maroilles is a protected "
               "cheese name and is kept as written. Pathogen \"Bacillus cereus\" "
               "and the tier-guard forcing of Tier 1 are untouched.]" % STAMP),
    ),
    "https://rappel.conso.gouv.fr/fiche-rappel/24196/interne": dict(
        product=("Apple juice, 1 L glass bottle, lot 2609023, best before "
                 "11/09/2028"),
        reason=("Presence of patulin above the regulatory limit. A high patulin "
                "level can cause nausea, digestive upset and vomiting."),
        notes=(" [original product: jus de pommes 1l]"
               " [original Reason (fr): \"Présence de patuline supérieur à la "
               "norme\"]"
               " [%s: read on fiche 24196 (Fiche réf. 2026-01-0145 • Version 3, "
               "date 01/12/2026): H1 \"Jus de pomme 1L\", brand \"Vergers de "
               "griffarin\", \"Origine de la fiche : VERGERS DE GRIFFARIN earl "
               "vergers de griffarin\", Conditionnement \"bouteille verre de 1L\", "
               "Lot \"2609023\", \"Date de durabilité minimale 11/09/2028\", "
               "Risques \"Patuline\", \"Description complémentaire du risque : le "
               "risque d'un taux de patuline élevé peut provoquer des nausées, des "
               "troubles digestifs et des vomissements.\", \"Départements : "
               "CHARENTE-MARITIME (17)\", Distributeurs \"vente directe\". The "
               "fiche prints no GTIN, so none is recorded, and no measured "
               "patulin figure is printed, so none is asserted. The fiche's own "
               "\"supérieur\" (for \"supérieure\") is kept in the original above. "
               "Pathogen \"Mycotoxin\" and Tier 2 are untouched.]" % STAMP),
    ),
}

# ── 2+3. The two published rows that leave Recalls ────────────────────────
REMOVALS = {
    "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe/kontakte-faq": (
        "%s: REMOVED FROM Recalls — broken provenance and a duplicate. (1) The "
        "cited URL is AGES's \"Produktwarnungen & Produktrückrufe - Kontakte & "
        "FAQ\" page, read today; its own meta description is \"Hier finden Sie "
        "wichtige Kontakte sowie Fragen & Antworten zu den AGES "
        "Produktwarnungen\". It is the same help page for every Austrian warning "
        "and identifies no recall (R3). The identical URL also sits on "
        "Weekly_Rejected[494], a Wittenseer Quelle soft-drink row, and on six "
        "further archive rows whose Product is the page's own title. (2) No AGES "
        "notice for this recall was found: the produktwarnung.eu article this row "
        "was discovered from (2026/11/21/rueckruf-glykoalkaloide-in-parmentine-"
        "festkochenden-speisekartoffeln-via-kaufland/39487, read today) carries no "
        "ages.at link and names Kaufland Warenhandel GmbH and a French supplier, "
        "so Source \"AGES (AT)\" and Country \"Austria\" are not established. (3) "
        "The recall IS published, correctly, as the BVL (DE) row citing "
        "lebensmittelwarnung.de/.../261121_22_BW_Kartoffeln.html — read today: "
        "\"Parmentine Speisekartoffeln rot festkochend,1,5 Kilogramm\", Losnummer "
        "26128774, Packdatum 4205 AF, GTIN 3360190017842, GGN 4050373936563, "
        "\"In den Kartoffeln wurden erhöhte Gehalte an Glykoalkaloiden "
        "nachgewiesen\", Meldungserstellung durch Baden-Württemberg, \"Vertrieb "
        "über: Bundesweit über Kaufland\". The published Product here, \"Fried "
        "potatoes\", was also wrong: \"Speisekartoffeln festkochend\" is "
        "firm-cooking table potatoes. This row cannot be repaired in place "
        "because its only honest URL is the BVL row's. The hazard is NOT "
        "dismissed — it stays published on that row." % STAMP),
    "https://www.salute.gov.it/new/sites/default/files/external_data/"
    "avvisi_sicurezza_alimentare/REVOCADIRICHIAMO_1796052800.pdf": (
        "%s: REMOVED FROM Recalls — this is the REVOCATION of a recall, published "
        "as a Tier-1 Salmonella recall. The document is "
        "REVOCADIRICHIAMO_1796052800.pdf, \"REVOCA DI RICHIAMO\", and the row's "
        "own Reason states it: \"Revoked recall after official sampling by the "
        "competent authority with favorable result: Salmonella absent in all "
        "sampled units\". A revocation withdraws a regulatory action rather than "
        "being one, so R2 fails, and the published Pathogen \"Salmonella absent\" "
        "is the negation of a finding feeding the register's pathogen counts and "
        "the alert vocabulary. THIS IS A CONTENT VERDICT, read off this row's own "
        "URL and its own Reason, and not a statement about reachability. The "
        "ORIGINAL Poggino Salmonella recall of 18.11.2026 was never published — "
        "it exists only as rows discovered from a news story, citing that story "
        "rather than the Ministry's own notice (Rejected and Weekly_Rejected, "
        "\"Salsiccia stagionata richiamata per Salmonella\"). Those are "
        "annotated today and left archived on that same ground. Publish the "
        "Ministry's ORIGINAL richiamo document if it is located — not this "
        "revocation of it." % STAMP),
}

# Kept OUT of the rejection reason on purpose. pipeline/_url_guard.py treats
# "browser validation", "captcha" and "challenge page" in a rejection reason as
# a REACHABILITY refusal and refuses to let such a reason bar a row that holds
# an authority URL — which is right, and is why the caveat belongs in the
# archived row's Notes rather than in the verdict that bars it. The verdicts
# above rest on each row's own URL and its own stored fields, not on a fetch.
REMOVAL_NOTES = {
    "https://www.salute.gov.it/new/sites/default/files/external_data/"
    "avvisi_sicurezza_alimentare/REVOCADIRICHIAMO_1796052800.pdf": (
        " [%s: salute.gov.it served this session a Gcore browser-validation "
        "challenge, so the PDF was not read. Nothing in the verdict rests on "
        "that: the document's own filename is REVOCADIRICHIAMO and the row's "
        "own Reason already states the recall was revoked after official "
        "sampling found Salmonella absent in all sampled units. If the PDF is "
        "read later and says something else, the verdict should be revisited.]"
        % STAMP),
}

# ── 4. Pending row that is not a recall ───────────────────────────────────
PENDING_REJECTIONS = {
    "https://www.salute.gov.it/new/it/tema/valutazione-e-comunicazione-del-rischio-alimentare/": (
        "[%s] NOT A RECALL, AND REJECTED FOR THE SECOND TIME. This URL is the "
        "Ministero della Salute's standing TOPIC page on food-risk assessment and "
        "communication (\"tema\" is Italian for topic), not a per-recall notice: "
        "R3 and R2 both fail. The row's Product, \"Valutazione e comunicazione del "
        "...\", is the page heading cut off mid-title by the search snippet it was "
        "extracted from, its Reason text is Regulation (EU) 2024/2895 on Listeria "
        "monocytogenes in ready-to-eat foods — a rule change, not a withdrawal — "
        "and it has no Date. The 2026-12-01 morning fix rejected this exact URL "
        "with that reason written in (Rejected, ScrapedAt 2026-12-01T00:11:39Z); "
        "the DDGS gap finder queued it again at 2026-12-02T00:11:41Z, and the "
        "re-queued row held "
        "tests/test_an_agency_headline_is_not_a_firm_and_a_food.py red on main "
        "this morning. A rejection that must be repeated nightly is not a filter, "
        "so the URL shape /tema/<slug>/ is refused from today in "
        "pipeline/_url_filters.py and in its three private mirrors "
        "(merge_master._GENERIC_URL_PATTERNS, _gap_finder_guards, "
        "review/url_validator), held by "
        "tests/test_a_help_or_topic_page_is_not_a_recall.py." % STAMP),
}

# ── 5. Archive rows that share a URL with a published recall ──────────────
SUPERSEDE = {
    "https://www.fsis.usda.gov/recalls-alerts/"
    "fsis-issues-public-health-alert-meat-and-poultry-products-containing-biscuits": (
        "[SUPERSEDED %s — DUPLICATE. The archived verdict is \"Arrived already "
        "marked rejected; confirmer did not re-review\", which is a statement "
        "about the review path and not about the recall. The recall is PUBLISHED "
        "in Recalls (Fresh & Ready Foods LLC, Listeria monocytogenes, Recall ID "
        "PHA-11142026) on this same URL, and the published copy wins. This "
        "archive row's own stored text, \"WASHINGTON, Nov. 14, 2026\", is the "
        "evidence recorded on the published row today for the date discrepancy "
        "flagged there.] " % STAMP),
    "https://www.gov.pl/web/gis/ostrzezenie-publiczne-dotyczace-zywnosci-"
    "stwierdzenie-przekroczenia-najwyzszego-dopuszczalnego-poziomu-"
    "ochratoksyny-a-w-mielonej-kawie": (
        "[SUPERSEDED %s — the archived verdict is not a content verdict. It reads "
        "\"llm-extraction-failed: Llama timeout or circuit-open; title-only "
        "fallback could not produce clean fields. Not a content verdict — "
        "re-extract when the box is up\", and the row was re-extracted: the "
        "recall is PUBLISHED in Recalls on this URL (Bialetti Industrie SpA, "
        "Perfetto Moka ground coffee, ochratoxin A above the maximum level, "
        "2026-11-18), with the producer and lots read on the GIS notice on "
        "2026-11-19. The published copy wins.] " % STAMP),
    "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe/kontakte-faq": (
        "[RESOLVED %s — NOT superseded: nothing of this row is published. The "
        "contradiction was that the PUBLISHED Parmentine row cited this same AGES "
        "contacts & FAQ page, which is a help page and not a per-recall notice; "
        "that published row is removed today and archived with its own verdict. "
        "This rejection therefore stands on its own terms. The URL shape is "
        "refused from today in pipeline/_url_filters.py and its three mirrors.] "
        % STAMP),
}

# ── 3b. The archived original Poggino recall, annotated not revived ───────
POGGINO_NOTE = (
    "[%s — CONTEXT, NOT A VERDICT CHANGE. This row is the original Poggino "
    "Salumi Salmonella recall of 18.11.2026, archived because it carries no "
    "regulator URL (news discovery only), and it stays archived for that "
    "reason. Recorded here because the Ministero della Salute's REVOCATION of "
    "that recall (REVOCADIRICHIAMO_1796052800.pdf) had been PUBLISHED in "
    "Recalls as a Tier-1 Salmonella recall and is removed today: per its own "
    "stored Reason the recall was revoked after official sampling found "
    "Salmonella absent in all sampled units. So the register now records "
    "neither the recall nor its revocation, which is correct while no official "
    "richiamo URL has been found. If the Ministry's original richiamo PDF is "
    "located, this row can be re-promoted from it.] " % STAMP)

# ── 6. BVL dates later than the date in the row's own URL path ────────────
DATE_FIXES = {
    "https://www.lebensmittelwarnung.de/___lebensmittelwarnung.de/Meldungen/2026/"
    "11_November/261121_22_BW_Kartoffeln/261121_22_BW_Kartoffeln.html": dict(
        date="2026-11-21",
        notes=(" [%s: Date was 2026-11-23, two days after publication. Read on "
               "the notice today: \"Datum der ersten Veröffentlichung "
               "21.11.2026\", \"Letzte Aktualisierung 21.11.2026\", and the "
               "notice's own URL path says 261121. report_week recomputed by "
               "pipeline.merge_master.compute_report_week: W48 -> W47. Both weeks "
               "are rebuilt by tools/rebase_and_verify.py; the row stays inside "
               "November either way, so no monthly total moves.]" % STAMP),
    ),
    "https://www.lebensmittelwarnung.de/___lebensmittelwarnung.de/Meldungen/2026/"
    "10_Oktober/261015_16_SH_ESN_Designer_Protein_Bar/"
    "261015_16_SH_ESN_Designer_Protein_Bar_Meldung.html": dict(
        date="2026-10-15",
        notes=(" [%s: Date was 2026-10-16, one day after the publication date in "
               "the notice's own URL path (261015). Same shape as the 261121 row "
               "whose notice was read today. report_week is unchanged (W42) "
               "because both dates fall in the same report week, so no report "
               "number moves.]" % STAMP),
    ),
    "https://www.lebensmittelwarnung.de/___lebensmittelwarnung.de/Meldungen/2026/"
    "10_Oktober/261006_04_NI_Schneiders_hausgemachter_Kochk%C3%A4se_mit_K%C3%BCmmel_200g/"
    "261006_04_NI_Schneiders_hausgemachter_Kochk%C3%A4se_mit_K%C3%BCmmel_200g.html": dict(
        date="2026-10-06",
        notes=(" [%s: Date was 2026-10-07, one day after the publication date in "
               "the notice's own URL path (261006). report_week unchanged (W41).]"
               % STAMP),
    ),
}

# ── 7. Flagged, not changed ───────────────────────────────────────────────
FLAG_ONLY = {
    "https://www.fsis.usda.gov/recalls-alerts/"
    "fsis-issues-public-health-alert-meat-and-poultry-products-containing-biscuits": (
        " [%s — DATE DISCREPANCY, FLAGGED FOR GEORGE, NOT CHANGED. This row's "
        "Date is 2026-12-01 and its report_week W49, but its own Reason carries "
        "\"Recall ID PHA-11142026\" and the Weekly_Rejected row on this SAME URL "
        "stores the alert's own opening line, \"WASHINGTON, Nov. 14, 2026\". Both "
        "point at 14 November 2026, and the row was discovered via "
        "foodsafetynews.com with DateAdded 2026-12-02, which is the shape of a "
        "discovery date written into Date. fsis.usda.gov could not be read from "
        "this session (the agent proxy refuses the host and WebFetch returns a "
        "client error), so it is not established whether FSIS re-issued or "
        "expanded the alert on 1 December. Correcting Date to 2026-11-14 would "
        "move this row from the OPEN week W49 into week 46 and into November — a "
        "closed month whose report is published and whose subscriber email has "
        "gone out — and would take November from 318 recalls to 317 before "
        "today's two removals. No field is changed here. George decides: either "
        "the alert is dated 14 November and the row moves, or FSIS re-issued it "
        "and the row is right as published.]" % STAMP),
}


# ── 8. Pending rows that pass the gate but must not publish as they are ───
# promote_gate_passing reports two rows passing the full publish gate. Both
# are real, in-scope recalls dated 2026-12-02, and both would publish a field
# that is wrong, so they are repaired here and promoted by the offline
# promoter in the same pass.
PENDING_FIELD_FIXES = {
    # The register's own house label for this hazard, already published twice.
    "https://www.mattilsynet.no/tilbakekallinger/tilbakekalling-av-monster-"
    "energy-utvides-health-and-sports-nutrition-group-ab-og-proteinfabrikken-"
    "as-tilbakekaller-24-varianter": dict(
        pathogen="Unapproved food additive (L-carnitine-L-tartrate)",
        product=("Monster Energy — 24 variants recalled as the recall is "
                 "extended (Monster Energy, 24 varianter)"),
        notes=(" [original product: Energy drink]"
               " [original Pathogen: L-karnitin-L-tartrat exceeding limit]"
               " [%s: the gate refused this row as \"Pathogen "
               "'L-karnitin-L-tartrat exceeding limit' matches no word any "
               "subscriber alert offers\". It is the THIRD notice in "
               "Mattilsynet's Monster Energy series and the register already "
               "publishes the first two (2026-11-26 Olenka Delikatesser AS, "
               "2026-11-27 Normal AS) under the house label used here — same "
               "regulator, same substance, same hazard class. Only the label is "
               "normalised; the substance is the row's own "
               "\"L-karnitin-L-tartrat\" and the Reason, which states it is not "
               "permitted in energy drinks in Norway, is untouched. The alert "
               "vocabulary is widened in the same pass "
               "(tools/alert_vocab.py) so the regulator's own spelling is "
               "reachable without a hand repair next time. Product was the "
               "bare words \"Energy drink\"; the row's OWN URL slug names it — "
               "\"tilbakekalling-av-monster-energy-utvides-...-tilbakekaller-"
               "24-varianter\", the Monster Energy recall EXTENDED to 24 "
               "variants by Health and Sports Nutrition Group AB and "
               "Proteinfabrikken AS. mattilsynet.no returned a client error to "
               "this session, so the notice was not read and the 24 variants "
               "are NOT listed individually: only what the URL prints is "
               "recorded.]" % STAMP),
    ),
    # Product contradicted by the row's own URL.
    "https://www.salute.gov.it/new/sites/default/files/external_data/"
    "avvisi_sicurezza_alimentare/Cartello%20di%20richiamo%20confettura%20extra%20"
    "di%20zucchine%2C%20limone%20e%20menta_1796216571.pdf": dict(
        product=("Extra jam of courgette, lemon and mint (confettura extra di "
                 "zucchine, limone e menta)"),
        notes=(" [original product: Pickled zucchini, lemon, and mint]"
               " [%s: the row's OWN URL names the product — the recall notice "
               "is \"Cartello di richiamo confettura extra di zucchine, limone e "
               "menta\". \"Confettura extra\" is a jam or preserve, not a "
               "pickle, and \"Pickled\" was the news story's word. Nothing is "
               "added: the courgette, lemon and mint are the ones the URL "
               "prints. salute.gov.it serves this session a Gcore "
               "browser-validation challenge, so the PDF itself was not read "
               "and no lot, weight or date is recorded. The hazard (potential "
               "botulism risk from pH and water activity) is the row's own and "
               "is untouched.]" % STAMP),
    ),
    # Non-English Product and Company/Brand on a row about to publish.
    "https://www.recall.caa.go.jp/result/detail.php?rcl=00000036222&screenkbn=01": dict(
        company="Nakamiya Shoten",
        brand="Nakamiya Shoten",
        product=("Dried young sardines (shirasu-boshi), 30% reduced salt, 50 g, "
                 "sold frozen"),
        # No %-formatting in this entry: the literal carries "30%" in
        # Japanese product text, and STAMP is concatenated instead.
        notes=(" [original company: 中宮商店] [original brand: 中宮商店]"
               " [original product: しらす干し 塩分30%カット 50g]"
               " [" + STAMP + ": translated from the row's OWN stored notice "
               "text before promotion — recall.caa.go.jp serves this session a "
               "WAF 403 and the page was not read. しらす干し (shirasu-boshi) is "
               "dried young sardines/whitebait; 塩分30%カット is a 30 per cent "
               "salt reduction; （冷凍保管時で販売）is sold under frozen storage. "
               "中宮商店 publishes no English name, so the standard "
               "romanization \"Nakamiya Shoten\" is used, per the operator rule "
               "of 2026-10-01. The hazard is the row's own "
               "ふぐの稚魚のようなものの混入 — contamination with what appear to "
               "be juvenile pufferfish — and is already in English in the "
               "Reason. NOTE FOR REVIEW: the notice's own 対応開始日 (response "
               "start date) is 2026年11月28日, four days before the Date the "
               "collector recorded (2026-12-02, equal to its ScrapedAt); the "
               "CAA record's own publication date is not in the row's text, so "
               "Date is left as collected rather than guessed.]"),
    ),
}


def _key(u):
    from pipeline.merge_master import _normalize_url_for_dedup
    return _normalize_url_for_dedup(str(u or "").strip())


def _append_notes(cell_value, addition):
    from pipeline._notes import append_stamp
    return append_stamp(str(cell_value or ""), addition.strip())


def main() -> int:
    if not XLSX.exists():
        raise SystemExit(f"workbook not found: {XLSX}")
    from pipeline.merge_master import compute_report_week

    wb = openpyxl.load_workbook(XLSX)
    rec = wb["Recalls"]
    hdr = [c.value for c in rec[1]]
    ci = {str(c): i + 1 for i, c in enumerate(hdr)}

    # ── 1. translations ───────────────────────────────────────────────────
    done, seen = 0, set()
    for row in range(2, rec.max_row + 1):
        k = _key(rec.cell(row, ci["URL"]).value)
        for target, fix in REPAIRS.items():
            if _key(target) != k:
                continue
            seen.add(target)
            if fix.get("product"):
                rec.cell(row, ci["Product"]).value = fix["product"]
            if fix.get("reason"):
                rec.cell(row, ci["Reason"]).value = fix["reason"]
            cur = str(rec.cell(row, ci["Notes"]).value or "")
            for stale in ("[needs cleanup: Reason not in English]",
                          "[needs cleanup: Product not in English]",
                          "[needs cleanup: Company/Brand not in English]"):
                cur = cur.replace(stale, "").replace("  ", " ")
            rec.cell(row, ci["Notes"]).value = _append_notes(cur.strip(),
                                                             fix["notes"])
            if "LastUpdated" in ci:
                rec.cell(row, ci["LastUpdated"]).value = TODAY
            done += 1
            print(f"  Recalls:{row}: translated + stamp cleared")
    missing = sorted(set(REPAIRS) - seen)
    if missing:
        print(f"  !! REPAIR TARGET NOT FOUND: {missing}")

    # ── 6. date corrections ───────────────────────────────────────────────
    dates_fixed = 0
    for row in range(2, rec.max_row + 1):
        k = _key(rec.cell(row, ci["URL"]).value)
        for target, fix in DATE_FIXES.items():
            if _key(target) != k:
                continue
            old = str(rec.cell(row, ci["Date"]).value or "")[:10]
            if old == fix["date"]:
                continue
            rec.cell(row, ci["Date"]).value = fix["date"]
            if "report_week" in ci:
                rec.cell(row, ci["report_week"]).value = \
                    compute_report_week(fix["date"])
            rec.cell(row, ci["Notes"]).value = _append_notes(
                rec.cell(row, ci["Notes"]).value, fix["notes"])
            if "LastUpdated" in ci:
                rec.cell(row, ci["LastUpdated"]).value = TODAY
            dates_fixed += 1
            print(f"  Recalls:{row}: Date {old} -> {fix['date']}, "
                  f"report_week {compute_report_week(fix['date'])}")

    # ── 7. flag only ──────────────────────────────────────────────────────
    flagged = 0
    for row in range(2, rec.max_row + 1):
        k = _key(rec.cell(row, ci["URL"]).value)
        for target, note in FLAG_ONLY.items():
            if _key(target) != k:
                continue
            if STAMP + " — DATE DISCREPANCY" in str(
                    rec.cell(row, ci["Notes"]).value or ""):
                continue
            rec.cell(row, ci["Notes"]).value = _append_notes(
                rec.cell(row, ci["Notes"]).value, note)
            flagged += 1
            print(f"  Recalls:{row}: date discrepancy flagged, no field changed")

    # ── 2+3. removals: Recalls, its Weekly_Review copy, and Pending ───────
    arch = wb["Rejected"]
    ah = [c.value for c in arch[1]]
    removed = 0
    for url, reason in REMOVALS.items():
        k = _key(url)
        for sheet in ("Recalls", "Weekly_Review", "Pending"):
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
                if sheet == "Recalls":          # archive the published copy only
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
                sh.delete_rows(r, 1)
                removed += 1
                print(f"  {sheet}:{r}: removed ({url[:60]}…)")

    # ── 4. Pending rejections ─────────────────────────────────────────────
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
                elif h == "Notes":
                    out.append("REJECTED: " + reason + " || "
                               + str(src.get("Notes") or ""))
                else:
                    out.append(src.get(h, ""))
            arch.append(out)
            pend.delete_rows(r, 1)
            rejected += 1
            print(f"  Pending:{r}: rejected (topic page)")

    # ── 8. Pending field repairs before the promoter runs ─────────────────
    pf = 0
    ph2 = [c.value for c in pend[1]]
    pci = {str(c): i + 1 for i, c in enumerate(ph2)}
    for row in range(2, pend.max_row + 1):
        k = _key(pend.cell(row, pci["URL"]).value)
        for target, fix in PENDING_FIELD_FIXES.items():
            if _key(target) != k:
                continue
            for field in ("product", "reason", "company", "brand", "pathogen"):
                if fix.get(field):
                    pend.cell(row, pci[field.capitalize()]).value = fix[field]
            cur = str(pend.cell(row, pci["Notes"]).value or "")
            for stale in ("[needs cleanup: Reason not in English]",
                          "[needs cleanup: Product not in English]",
                          "[needs cleanup: Company/Brand not in English]"):
                cur = cur.replace(stale, "").replace("  ", " ")
            pend.cell(row, pci["Notes"]).value = _append_notes(cur.strip(),
                                                               fix["notes"])
            pf += 1
            print(f"  Pending:{row}: fields repaired before promotion")

    # ── 5. archive annotations ────────────────────────────────────────────
    annotated = 0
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
            k = _key(a.cell(r, h.index("URL") + 1).value)
            for url, note in SUPERSEDE.items():
                if _key(url) != k:
                    continue
                cur = str(a.cell(r, col).value or "")
                if STAMP in cur:
                    continue
                a.cell(r, col).value = note + cur
                # Only a genuine SUPERSEDED verdict gets the Reviewed stamp.
                # The AGES FAQ note says in terms that it is NOT superseded —
                # nothing of those rows is published — so stamping them
                # SUPERSEDED would contradict the note beside it.
                if "Reviewed" in h and note.lstrip().startswith("[SUPERSEDED"):
                    a.cell(r, h.index("Reviewed") + 1).value = "SUPERSEDED"
                annotated += 1

    # ── 3b. the archived original Poggino rows ────────────────────────────
    pog = 0
    for name in ("Weekly_Rejected", "Rejected"):
        a = wb[name]
        h = [c.value for c in a[1]]
        col = next((h.index(c) + 1 for c in ("RejectionReason", "RejectReason")
                    if c in h), None)
        if col is None:
            continue
        pi = h.index("Product") + 1 if "Product" in h else None
        for r in range(2, a.max_row + 1):
            prod = str(a.cell(r, pi).value or "") if pi else ""
            if "salsiccia stagionata richiamata per salmonella" not in prod.lower():
                continue
            cur = str(a.cell(r, col).value or "")
            if STAMP in cur:
                continue
            a.cell(r, col).value = POGGINO_NOTE + cur
            pog += 1

    wb.save(XLSX)
    wb.close()

    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: "
          f"{mirror_json_from_xlsx(XLSX, JSON_MIRROR)} rows")
    print(f"PENDING_FIELDS_FIXED={pf}")
    print(f"TRANSLATED={done} DATES_FIXED={dates_fixed} FLAGGED={flagged} "
          f"ROWS_REMOVED={removed} PENDING_REJECTED={rejected} "
          f"ARCHIVE_ANNOTATED={annotated} POGGINO_ANNOTATED={pog}")
    if missing:
        return 1
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
