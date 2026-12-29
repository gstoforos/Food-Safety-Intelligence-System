# -*- coding: utf-8 -*-
"""FSIS alert vocabulary — the single source of truth.

THE PROBLEM THIS SOLVES
-----------------------
`docs/alerts.html` offers a subscriber a fixed list of words. The Apps Script
mailer then decides, for each new register row, whether that word matches. Up
to 2026-09-14 the two sides did not share a definition:

  * alerts.html said, in a comment, "the backend matches on exact string
    equality so the Apps Script reuses this list". It does not, and never did.
  * The Apps Script truncated the subscriber's word to its first token
    (`v.split(/[\\s/()]/)[0]`), so the rule "Clostridium botulinum" became
    "clostridium" and matched *Clostridium perfringens*. That is the wrong
    email George received on 13 Sep.
  * Several offered words could never match anything the pipeline emits —
    "Undeclared allergen" (blocked by the publish gate), "Rotavirus",
    "Toxoplasma", "Trichinella", "Cryptosporidium" (no PATHOGEN_RULES entry,
    no register row, ever).

So a subscriber could pick a word that silently never fires, or pick a word
and be emailed about a different organism.

THE CONTRACT
------------
Every term offered in alerts.html is a key of one of the maps below, and the
Apps Script matches using exactly these token lists. Nothing is inferred, no
word is split at runtime, and a term may only be offered if it is *producible*:

  provenance "rules"  — the label is in scrapers/_models.PATHOGEN_RULES or
                        _TIERS, so normalize_pathogen() can emit it whether or
                        not a row exists yet (Yersinia, Shigella, Brucella).
  provenance "rows"   — no normaliser entry, but the register demonstrably
                        holds rows with this hazard as free text written by the
                        review agents (foreign material, heavy metals, ...).

tests/test_alert_vocab.py enforces both halves: producibility, and that the
generated .gs and alerts.html arrays are byte-identical to what this file
generates.

MATCHING RULE (identical in Python and in the .gs)
--------------------------------------------------
A token matches when it occurs in the haystack on word boundaries, tolerating
a trailing plural "s":

    \\b<token>s?\\b      (leading \\b only if the token starts with a word
                         character; trailing s?\\b only if it ends with one)

The boundary is load-bearing. Without it an "E. coli" rule matches
"Coliform / total bacterial count" through the substring "coli"; a "nut" token
matches "minute"; a "cod" token matches most of the seafood register.

Haystacks:
    pathogen  -> row["Pathogen"]
    product   -> row["Product"] + " " + row["Reason"]
    country   -> row["Country"]
    brand     -> row["Brand"] + " " + row["Company"]   (free text, not a vocab)
"""

from __future__ import annotations

import re

# --------------------------------------------------------------------------
# Pathogen / hazard
# --------------------------------------------------------------------------
# Ordered as the subscriber sees them: bacteria, viruses, parasites, then
# toxins and chemical / physical hazards. Coverage figures in the comments are
# against the 1,693 published rows as of 2026-09-14; 0 is fine when provenance
# is "rules" — it means the organism is recognised but has not appeared yet.

PATHOGEN: dict[str, list[str]] = {
    # --- bacteria -------------------------------------------------------
    "Listeria": ["listeria"],                                       # 616
    "Salmonella": ["salmonella", "salmonelle"],                     # 506
    "E. coli / STEC": ["e. coli", "e.coli", "escherichia coli",
                       "stec", "vtec", "ehec", "shiga toxin",
                       "o157", "o104", "o121", "o26", "o45",
                       "o103", "o111", "o145", "o168"],             # 123
    "Clostridium botulinum": ["botulinum", "botulism", "botulisme"],  # 19
    "Clostridium perfringens": ["perfringens"],                     # 2
    "Bacillus cereus / cereulide": ["bacillus cereus", "b. cereus",
                                    "cereulide", "emetic toxin"],   # 42
    "Campylobacter": ["campylobacter"],                             # 3
    "Vibrio": ["vibrio", "vulnificus", "parahaemolyticus",
               "cholerae", "cholera", "alginolyticus"],             # 1
    "Cronobacter": ["cronobacter", "sakazakii"],                    # 2
    # 2026-10-29. The first Pseudomonas row in the register — Ministero
    # della Salute (IT), San Zaccaria mineral water, Fonti Terme di
    # Brennero Srl, 2026-10-28, "Potential presence of Pseudomonas
    # aeruginosa". No offered word reached it, so a subscriber watching
    # bottled water would not have been alerted; the same morning the
    # curator refused the hazard outright because
    # _publish_gate.HAZARD_CLASS_KEYWORDS had no word for it either.
    # Genus and species both, because bottled-water notices write either.
    "Pseudomonas aeruginosa": ["pseudomonas", "aeruginosa"],        # 1
    "Staphylococcus aureus / enterotoxin": ["staphylococcus",
                                            "staph. aureus", "s. aureus",
                                            "staphylococcal",
                                            "entérotoxine"],        # 7
    # 2026-10-25. RappelConso fiche 23918 (Ferme de Larcher, tête de veau
    # en gelée, published 23.10.2026) states its hazard as ASR —
    # anaérobies sulfito-réducteurs, the Clostridium-class sulphite-
    # reducing anaerobe count — and its risk as foodborne toxi-infection
    # with abdominal cramps and diarrhoea. Published, Tier 3, and reachable
    # by no offered word: test_every_row_matches_at_least_one_pathogen_term
    # was RED on main at 9e2626da with exactly ['ASR', 'asr'].
    #
    # Its own term rather than a line under "Mold / spoilage" (where
    # "coliform" and "total bacterial count" live): those are counts with no
    # stated illness, this is a notice naming an illness. A subscriber
    # filtering for bacterial hazards should see it.
    "Sulphite-reducing anaerobes (ASR)": [
        "sulphite-reducing anaerobe", "sulfite-reducing anaerobe",
        "sulphite reducing anaerobe", "sulfite reducing anaerobe",
        "anaérobies sulfito-réducteurs", "anaerobies sulfito-reducteurs",
        "asr"],                                                     # 1
    "Yersinia": ["yersinia", "enterocolitica"],                     # 0  (rules)
    "Shigella": ["shigella"],                                       # 0  (rules)
    "Brucella": ["brucella", "brucellosis"],                        # 0  (rules)

    # --- viruses --------------------------------------------------------
    "Norovirus": ["norovirus", "norwalk"],                          # 19
    "Hepatitis A": ["hepatitis a"],                                 # 4

    # --- parasites ------------------------------------------------------
    "Cyclospora": ["cyclospora"],                                   # 1

    # --- mycotoxins -----------------------------------------------------
    "Aflatoxin": ["aflatoxin"],                                     # 149
    # ── 2026-09-28. Both rows below are ACCURATE; neither reached a
    # subscriber, because no offered word matched them. Flagged by the
    # nightly operator on 09-27 and again by the morning sweep on 09-28, and
    # the fix did not survive into main either time — this is the third
    # rediscovery, so it is written down here with its reason.
    #
    # Pyrrolizidine alkaloids: plant toxins that carry over into herbal teas
    # and honey, hepatotoxic and EU-regulated. A real hazard class, already
    # in scrapers/_pathogen_vocab.py and in _publish_gate; only the
    # subscriber vocabulary was missing it. GIS (PL) 2026-09-10, Herbapol
    # Lublin, Zielnik Polski.
    "Pyrrolizidine alkaloids": ["pyrrolizidine", "alkaloid"],
    # Unspecified microbiological contamination: RappelConso 2026-09-17,
    # Carrefour France. The nightly operator called this "a product decision,
    # not a bug", and was right that it is a decision — so here it is, made
    # explicitly: a recall the regulator issued for a microbiological hazard
    # it did not name is still a microbiological hazard, and a subscriber
    # filtering for those should see it. Withholding an alert because the
    # regulator was unspecific tells the subscriber less than the regulator
    # did. If you disagree, delete this line — the row stays accurate either
    # way, it simply stops reaching anyone.
    "Unspecified microbiological contamination": [
        "unspecified microbiological", "microbiological contamination",
        # 2026-10-10: RappelConso 23698 canned king crab, "suspected
        # microbiological risk (container swelling)".
        "microbiological risk",
        # ── THE FRENCH RISK CATEGORY ITSELF (morning fix 2026-12-23) ─────
        # RappelConso files a recall whose cause is a FAILED PROCESS rather
        # than a found organism under its own risk heading "Autres
        # contaminants biologiques", and names no organism at all. Two such
        # fiches of 21/12/2026 were missing from the register this morning,
        # both SARL Nord Aveyron Porcs / LA DROSERA GOURMANDE:
        #   24402  "resultats d'analyse de stabilite non-conforme"
        #   24403  "valeurs sterilisatrices non validees"
        # On a shelf-stable meat conserve an unvalidated sterilisation value
        # is the textbook Clostridium botulinum hazard, but the notice does
        # not say so, and rule 4 of this pass forbids writing an organism
        # the page does not name. So the Pathogen is the fiche's own risk
        # category, translated — and NO term in this vocabulary reached it,
        # so the publish gate's reachability rule held both rows. The gate
        # was right and the vocabulary was short.
        #
        # This is the alert a subscriber would already pick for the hazard:
        # the register's precedent for the same shape, published fiche
        # 24125 of 2026-11-20 (Lait Prairies du Boulonnais, "microbiological
        # stability test ... potentially pathogenic microorganism"), is
        # reached by "microbiological contamination" above. Both the English
        # and the French wording are added, because the French is what the
        # fiche prints and a future row may carry it untranslated.
        "biological contaminant", "contaminants biologiques",
        "sterilisation values not validated",
        "valeurs sterilisatrices non validees",
        "stability analysis", "analyse de stabilite"],
    "Ochratoxin": ["ochratoxin"],                                   # 91
    "Patulin": ["patulin"],                                         # 2
    "T-2 / HT-2 toxin": ["t-2", "ht-2", "t2 toxin"],                # 10
    "Deoxynivalenol (DON)": ["deoxynivalenol", "vomitoxin", "(don)"],  # 1
    "Zearalenone": ["zearalenone"],                                 # 2
    "Alternaria toxins": ["alternaria", "tenuazonic"],              # 5
    # Ergot alkaloids and Citrinin are PATHOGEN_RULES labels with no rows
    # and no expected traffic; they live here rather than as their own
    # subscriber terms.
    "Mycotoxins (other)": ["mycotoxin", "fumonisin", "citrinin",
                           "ergot"],                                # 14

    # --- natural toxins -------------------------------------------------
    "Histamine / scombrotoxin": ["histamine", "scombrotox"],        # 11
    "Marine / shellfish biotoxins": ["marine biotoxin", "biotoxin",
                                     "shellfish toxin",
                                     "paralytic shellfish",
                                     "lipophilic", "okadaic", "domoic",
                                     "saxitoxin", "tetrodotoxin",
                                     "ciguatoxin", "ciguatera",
                                     "phytoplankton"],              # 8
    "Mushroom / plant toxins": ["mushroom toxin", "amanita", "muscimol",
                                "muscaria", "hydrocyanic", "cyanogenic",
                                "solanine", "tropane",
                                # 2026-11-22: RappelConso 24142 potatoes.
                                "glycoalkaloid", "glycoalcalo",
                                "glykoalkaloid", "chaconine",
                                # 2026-09-30: FDA Niwali tejocote, yellow
                                # oleander — published, and reachable by no
                                # alert term until now.
                                "oleander", "cardiac glycoside",
                                # 2026-12-17: AESAN 2026_90 duck pâté.
                                "abrus", "abrin",
                                # 2026-12-23: GIS (PL) bitter apricot kernels.
                                "cyanide", "cyanogenic", "amygdalin"],                  # 4

    # --- chemical -------------------------------------------------------
    # "kadmium" added 2026-10-27. Livsmedelsverket published "Kadmium
    # exceeding limit" as the Pathogen of a Coop Sverige frozen-chili
    # recall on 2026-10-26 (the row's own Reason says "may contain
    # cadmium", so the English was in the row all along). No alert term
    # could reach it — test_alert_vocab::
    # test_every_row_matches_at_least_one_pathogen_term went red. The row
    # is translated, and the Swedish spelling is kept here so the NEXT one
    # is reachable before anybody translates it. No Nordic language is in
    # pipeline/_language._MARKERS, so a Swedish or Danish description field
    # is invisible to the language detector and this list is the only
    # thing standing between such a row and an unreachable hazard.
    # "thallium" added 2026-11-08. FDA published Snack Right Super Foods
    # (dba Brad's Raw Chips) "Due to Potential Thallium Contamination" on
    # 2026-11-03 — the row sat in Pending with an empty Pathogen, and the
    # morning-fix pass read the hazard off the FDA page. Thallium is a
    # heavy metal and heavy metals are in AFTS scope, but no term in this
    # list reached it, so the row would have published unalertable. Found
    # before publication, not after.
    # "lithium" / "litio" added 2026-12-20. The Ministero della Salute
    # withdrew Biomed S.r.l. "SERENITY+ ENERGIA POSITIVA" lithium spray on
    # 2026-12-09 — "presenza di una sostanza non autorizzata (litio) in
    # integratori alimentari" — and the row reached the publish gate with
    # Pathogen "Lithium exceeding limit", which NO term in this vocabulary
    # matched. An unapproved substance over a limit is in AFTS scope, so the
    # row would have published unalertable; the gate's reachability rule
    # held it in Pending instead, which is the gate working and the
    # vocabulary lagging. Lithium is an alkali metal and not, strictly, a
    # heavy metal — but "Heavy metals" is this vocabulary's bucket for metal
    # contaminants and it is the only term a subscriber can pick that would
    # ever reach the row. Found before publication, not after.
    "Heavy metals": ["heavy metal", "cadmium", "kadmium", "lead (",
                     "mercury", "arsenic", "molybdenum", "thallium"],
    # "lithium" / "litio" REMOVED 2026-12-27 — operator ruling: lithium in
    # a supplement is not in AFTS scope (see pipeline/_publish_gate.py).
    # "veterinary drug" and "doxycycline" added 2026-11-08. Hong Kong CFS
    # announced on 2026-11-06 that an imported frozen chicken leg sample
    # carried doxycycline at 180 ppb against a 100 ppb limit, and the
    # importer recalled the batch. "veterinary medicine" and "veterinary
    # chemical" were both here; "veterinary drug" — the wording CFS itself
    # uses in its headline — was not. "residue" would have caught the
    # hazard only as long as the Pathogen keeps that word, which is a
    # thinner thread than it looks.
    # THE ACTIVE SUBSTANCE ON ITS OWN (morning fix 2026-11-23).
    #
    # Every pesticide hazard this register has ever published carries the
    # words "pesticide residue" as a parenthetical the enrichment adds —
    # "Procymidone (pesticide residue)", "Acetamiprid (pesticide residue)",
    # "Chlorpyrifos (pesticide residue) and unauthorized dye E 122",
    # "Pesticide residue exceeding limit (klorpirifos)". So "pesticide" and
    # "residue" have always been the thread the whole class hangs on, and
    # the note above already said that is thinner than it looks.
    #
    # It broke on 2026-11-23. Mattilsynet's own wording for the Hewad
    # Mohmand raisin recall of 18.11.2026 is "Chlorpyrifos exceeding limit",
    # with no parenthetical, and the collector wrote it through verbatim —
    # correctly. The row sat in Pending blocked by the publish gate's
    # unreachable-hazard rule, which is the gate doing its job; the defect
    # is that an in-scope hazard (R6 names pesticide residues explicitly)
    # had no word to reach it. Naming the actives removes the dependence on
    # a parenthetical that a faithful scrape has no reason to add.
    #
    # Only actives the corpus ALREADY contains are added, so every one is
    # producible (tests/test_alert_vocab::test_every_pathogen_term_is_
    # producible): chlorpyrifos ×4 incl. the Norwegian "klorpirifos",
    # acetamiprid ×2, procymidone, tolfenpyrad.
    "Pesticide / veterinary residues": ["pesticide", "veterinary medicine",
                                        "veterinary chemical",
                                        "veterinary drug", "doxycycline",
                                        "penicillin",
                                        "nitrofurazone", "chloramphenicol",
                                        "rodenticide", "residue",
                                        "chlorpyrifos", "klorpirifos",
                                        "acetamiprid", "procymidone",
                                        # 2026-12-05: Mattilsynet's VIET SAN
                                        # Dried Whole Chilli recall of
                                        # 02.12.2026 names three actives —
                                        # "ethion, fipronil (sum),
                                        # tolfenpyrad" — and only
                                        # "tolfenpyrad" had a word. The row
                                        # reached Pending with the
                                        # half-translated Pathogen "Plant
                                        # vernemidler exceeding limit" and
                                        # promote_gate_passing refused it as
                                        # unreachable. Renaming the Pathogen
                                        # to the register's own convention
                                        # reaches it through "pesticide",
                                        # but the two actives beside
                                        # tolfenpyrad would still be mute if
                                        # a regulator ever prints one on its
                                        # own, exactly as Mattilsynet
                                        # printed "Chlorpyrifos exceeding
                                        # limit" with no parenthetical on
                                        # 2026-11-23. Both are now in the
                                        # register, so both are producible.
                                        "ethion", "fipronil",
                                        "tolfenpyrad"],  # 6
    "Industrial chemical contaminant": ["pfoa", "pfas", "dioxin",
                                        # ── AN INDUSTRIAL SOLVENT IN A
                                        # DRINK (morning fix 2026-12-23).
                                        # FSA food alert FSA-FAFA-04-2026,
                                        # 22 December 2026, Bad Manners
                                        # Vodka, all bottle sizes, all
                                        # dates: the product "may contain
                                        # Isopropyl alcohol, an industrial
                                        # solvent that is not intended for
                                        # human consumption", and the FSA
                                        # risk statement says isopropyl
                                        # alcohol poisoning "in extreme
                                        # cases can be fatal". This
                                        # vocabulary's industrial bucket
                                        # held nine contaminants and not
                                        # one solvent, so a subscriber had
                                        # no term that reaches the row.
                                        # Added with the row, not after it.
                                        "isopropyl", "isopropanol",
                                        # 2026-11-30: RappelConso 24199,
                                        # Fuze Tea Peach, "Teneur en
                                        # chlorate non conforme" — the
                                        # publish gate has admitted
                                        # chlorate/perchlorate all along;
                                        # no alert term reached it.
                                        "chlorate",
                                        "ethylene oxide", "mineral oil",
                                        "moah", "mosh", "acrylamide",
                                        "melamine", "chemical hazard",
                                        # 2026-10-01: RappelConso 23655,
                                        # bisphenol A migrating from cans.
                                        "bisphenol",
                                        # 2026-10-26: RappelConso fiche
                                        # 23921 of 23/10/2026, GOLDEN
                                        # TURTLE wasabi crackers, "teneur
                                        # élevée en esters glycidyliques
                                        # d'acides gras". A refining-process
                                        # contaminant with its own limit in
                                        # Reg. (EU) 2023/915, and the French
                                        # fiche files it under "Autres
                                        # contaminants chimiques" — the term
                                        # this list already offers. No token
                                        # here reached it, so the hazard
                                        # would have published unalertable.
                                        "glycidyl", "glycidyle",
                                        "glycidylique",
                                        # 2026-11-27: Mattilsynet, Sunkost AS
                                        # "Sunkost Superfood kakaopulver"
                                        # (2026-11-26), "Polysykliske
                                        # aromatiske hydrokarboner (PAH) and
                                        # benzo(a)pyrene above the limit for
                                        # cocoa products". PAH and
                                        # benzo(a)pyrene have their own limits
                                        # in Reg. (EU) 2023/915 and are a
                                        # chemical contaminant, squarely in
                                        # AFTS scope — and no token here
                                        # reached them, so the publish gate
                                        # held the row rather than publish a
                                        # hazard no subscriber alert could
                                        # match. Same class as the glycidyl
                                        # esters gap above, found on a held
                                        # row rather than a published one.
                                        # "benzo" is the token, not
                                        # "benzo(a)pyrene": the matching rule
                                        # is \b<token>s?\b, so "benzo" reaches
                                        # "benzo(a)pyrene", "benzoapyrene" and
                                        # "benzopyrene" (a non-word character
                                        # follows in each), while the trailing
                                        # \b keeps it off "benzoate" — sodium
                                        # benzoate is a permitted preservative
                                        # and must not fire a contaminant
                                        # alert. pipeline/gap_finder/rules.py
                                        # has carried "pah" and "polycyclic
                                        # aromatic" since before this, so the
                                        # finder saw the hazard and only the
                                        # alert vocabulary did not.
                                        # "benzopyrene" written solid is its
                                        # own token for the same reason: no
                                        # non-word character follows "benzo"
                                        # there, so the boundary rule that
                                        # protects benzoate also hides it.
                                        "pah", "polycyclic aromatic",
                                        "polysykliske aromatiske",
                                        "benzo", "benzopyrene"],  # 5
    "Undeclared pharmacological ingredient": ["pharmacological", "yohimbine",
                                              "sildenafil", "tadalafil",
                                              # 2026-10-10: FDA Leader Formulas
                                              # pre-workout, DMAA (2026-10-07).
                                              "dimethylamylamine", "dmaa"],  # 2
    # 2026-10-01: RappelConso 23592 / 23594, hemp oils above the acute
    # reference dose for delta-9-THC — published and reachable by no term.
    "Cannabinoids above limit (THC)": ["delta-9-thc", "thc (",
                                       "tetrahydrocannabinol"],     # 2
    # 2026-10-30: CAA (JP) 00000036069, エスビーケー・トヤマ "パントテン酸300㎎",
    # 事由 "パントテン酸カルシウムの食品添加物使用基準違反" — a breach of the
    # food-additive usage standard for calcium pantothenate. Unapproved
    # additives over a limit are explicitly in AFTS scope, and no term here
    # reached the hazard: the gap was found before the row was published,
    # not after.
    #
    # It also picks up a hazard that was ALREADY published and unreachable —
    # "Chlorpyrifos (pesticide residue) and unauthorized dye E 122" matched
    # only on its pesticide half, so a subscriber watching additives never
    # heard about the dye.
    #
    # "additive" alone is not a token: it is a word that appears in the
    # PRODUCT category ("Ingredients / raw materials") and in ordinary
    # ingredient prose, and the pathogen haystack is the Pathogen field
    # alone, so the two-word forms are what keep it a hazard rule.
    "Unauthorised food additive": ["food additive", "additive usage standard",
                                   "unauthorised additive",
                                   "unauthorized additive",
                                   "unauthorised dye", "unauthorized dye",
                                   "unauthorised colour", "unauthorized color",
                                   "additive above",
    # ── THE ACTIVE SUBSTANCE, IN THE REGULATOR'S OWN SPELLING ────────────
    # (morning fix 2026-12-03)
    #
    # The 2026-11-29 pass closed this exact gap one gate earlier, in
    # _publish_gate.classify_hazard, and stopped there. Mattilsynet's
    # recall of 11 Monster Energy variants for L-carnitine-L-tartrate —
    # "et stoff som ikke er godkjent for bruk i energidrikker i Norge" —
    # is PUBLISHED twice in this register (2026-11-26 Olenka Delikatesser
    # AS, 2026-11-27 Normal AS) and both rows are reachable, but only
    # because a hand repair had already rewritten their Pathogen into the
    # house form "Unapproved food additive (L-carnitine-L-tartrate)",
    # which "food additive" above then matches.
    #
    # MEASURED 2026-12-03. The THIRD notice in the same series — "24
    # varianter", Health and Sports Nutrition Group AB and
    # Proteinfabrikken AS, 2026-12-01 — reached Pending carrying the
    # regulator's own spelling, "L-karnitin-L-tartrat exceeding limit",
    # and pipeline/promote_gate_passing.py refused it: "Pathogen
    # 'L-karnitin-L-tartrat exceeding limit' matches no word any
    # subscriber alert offers". So the register publishes this hazard when
    # a human renames it and refuses it when the regulator names it. A
    # vocabulary that only works after a repair is not a vocabulary.
    #
    # Named the way the pesticide block in _publish_gate.py is: only the
    # active this register ALREADY holds, in the spellings the Nordic
    # regulators actually print, so each needle is grounded in a notice.
    # "karnitin"/"carnitine" are not free-standing nutrients here — they
    # are the substance a recall names — and they are specific enough not
    # to collide with ordinary product prose, because the pathogen
    # haystack is the Pathogen field alone.
                                   "l-carnitine", "l-karnitin",
                                   "karnitin", "carnitine",
                                   "karnitin-l-tartrat",
                                   "carnitine-l-tartrate"],         # 1

    # --- novel foods -----------------------------------------------------
    # Added 2026-12-09 (morning fix pass), with the hazard itself.
    #
    # Ruokavirasto's notice of 03.12.2026, "Hyväksymätöntä uuselintarviketta
    # ravintolisissä", recalls all batches of THERA Nordic Oy's Rezcue and
    # Healia supplements for sinkkikarnosiini (zinc carnosine): an
    # UNAPPROVED NOVEL FOOD under Regulation (EU) 2015/2283, which may not
    # be placed on the market until EFSA has assessed it.
    #
    # Not an additive, so no word in the block above reaches it: a novel
    # food is a food, or a food ingredient, with no history of consumption
    # in the EU before 15 May 1997 — the regulator writes "novel food" and
    # never "additive". The row published today carries Pathogen
    # "Unapproved novel food (zinc carnosine)", and before this term it
    # matched nothing a subscriber is offered, which is what
    # test_every_row_matches_at_least_one_pathogen_term exists to catch.
    #
    # Two-word forms only, like every other entry in this half of the map:
    # a bare "novel" is an ordinary adjective. "uuselintarvike" and its
    # partitive/plural inflections are single Finnish compounds and carry
    # their own context.
    "Unapproved novel food": ["novel food", "novel-food",
                              "uuselintarvike", "uuselintarviketta",
                              "uuselintarvikkeita"],                # 1

    # --- physical / other -----------------------------------------------
    "Foreign material / physical hazard": ["foreign material", "foreign body",
                                           # 2026-10-29: FSANZ (AU) Bomberry
                                           # (2026-10-28) published with
                                           # Pathogen exactly "Foreign Matter".
                                           # "foreign material" and "foreign
                                           # body" were both present and
                                           # neither reaches it — the row was
                                           # invisible to every subscriber
                                           # alert. The bare noun "matter" is
                                           # too broad for a hazard label, so
                                           # the needle is the two-word phrase.
                                           "foreign matter",
                                           "physical/foreign", "physical hazard",
                                           "glass", "metal fragment",
                                           # 2026-11-13: the CFIA notice
                                           # "Various brands Alcoholic and
                                           # non-alcoholic beer recalled due
                                           # to pieces of metal" (2026-11-09)
                                           # reached Pending with Pathogen
                                           # exactly "Pieces Of Metal", and
                                           # the publish gate refused it:
                                           # "metal fragment" does not reach
                                           # it and no other token here does.
                                           # "pieces of metal" is CFIA's own
                                           # standing headline wording for
                                           # this hazard, so it is the needle
                                           # — the same discipline as
                                           # "veterinary drug" on 2026-11-08.
                                           # The BARE noun "metal" is NOT
                                           # used, deliberately: "heavy metal"
                                           # contains it, so every cadmium,
                                           # lead, mercury and thallium row
                                           # would fire the foreign-material
                                           # alert as well as its own. That
                                           # is why "plastic" could be bared
                                           # on 2026-10-14 and "metal" cannot.
                                           "pieces of metal", "metal piece",
                                           "metal shard",
                                           "shell fragment",
                                           "stones", "sand)",
                                           # 2026-10-10: BVL Schneider Kochkäse
                                           # (2026-10-07), "Plastic fragments" —
                                           # chased with the token "plastic
                                           # fragment". Four days later the
                                           # MAPAQ QC row of 2026-10-06 published
                                           # with Pathogen exactly "Plastic" and
                                           # no alert could reach it either, so
                                           # on 2026-10-14 the qualified tokens
                                           # ("hard plastic", "plastic fragment")
                                           # were replaced by the bare noun. The
                                           # pathogen haystack is row["Pathogen"]
                                           # ALONE — a hazard-label field — so
                                           # "plastic" is safe here in a way it
                                           # is NOT safe in _publish_gate (which
                                           # also reads Reason, where "sold in
                                           # plastic tubs" lives) or in
                                           # product_axes (which reads Product).
                                           "plastic"],               # 42
    "Mold / spoilage": ["mold", "spoilage", "organoleptic", "coliform",
                        "yeast growth",  # operator ruling 2026-12-28
                        "total bacterial count"],                   # 9
    "Rodent / pest contamination": ["rodent", "mouse contamination",
                                    "rat poison", "insect",
                                    "pest infestation"],            # 5
    # "sterilizing value" / "sterilising value" / "commercial sterility"
    # added 2026-12-29. RappelConso published four MAISON GINISTY verrine
    # recalls on 28/12/2026 (fiches 24515-24518) whose Motif is "VS
    # insuffisante" — valeur stérilisatrice insuffisante. The register's
    # own label for that hazard is "Loss of commercial sterility
    # (insufficient sterilization value)", which reaches this bucket only
    # through the substring "sterilization"; written the natural US way,
    # "sterilizing value", NO term here matched it, and the Abbott row of
    # 2026-12-26 ("Loss of commercial sterility (potential spoilage,
    # aseptically packaged)") reaches only "Mold / spoilage". A subscriber
    # who asks to be told about process deviations should get both.
    "Process deviation (sterilisation / pasteurisation)": [
        "sterilization", "sterilisation", "pasteurization",
        "pasteurisation", "process deviation",
        "sterilizing value", "sterilising value",
        "commercial sterility", "commercially sterile",
        "valeur sterilisatrice", "valeur stérilisatrice"],           # 2

    # --- inspection ------------------------------------------------------
    # Added 2026-09-25, with the hazard class itself. Without a subscriber
    # word, FSIS recall 022-2026 — Star Meat Delivery, 167,639 lb of raw
    # pork, beef and goat distributed nationwide under a counterfeit "EST.
    # 1363" mark, Class I — would have sat in the register reaching no
    # subscriber at all. test_every_row_matches_at_least_one_pathogen_term
    # is the test that says so, and it is the right test to have.
    #
    # NO BARE "inspection" TOKEN. The Prime Line / Ferrarini Listeria row
    # (2026-09-06) says "confirmed by FSIS routine import re-inspection
    # sampling", and "insanitary conditions found during inspection" is
    # standard wording on genuine pathogen notices. Every token below states
    # that inspection did NOT happen, or that its mark was faked.
    "Uninspected product / false inspection mark": [
        "uninspected", "without the benefit of inspection",
        "without the benefit of federal inspection",
        "without benefit of inspection", "produced without inspection",
        "false inspection mark", "false mark of inspection",
        "false usda mark", "hazard not assessed"],                  # 4
    # 2026-10-18 (operator: Kayem Foods, FSIS Class I, ~1.58 million lb of
    # ready-to-eat meat and poultry, "possible temperature abuse" — in
    # scope). A cold-chain failure names no measured hazard, so it is filed
    # with the hazard-not-assessed group, and needs its own alert words.
    "Temperature abuse / cold-chain failure": [
        "temperature abuse", "cold-chain", "cold chain",
        "temperature deviation"],
}

# Terms REMOVED from the old alerts.html list on 2026-09-14 and why. Kept here
# so the removal is not silently re-added by a later edit, and so the Apps
# Script can tell a legacy subscriber what happened to their rule.
RETIRED_PATHOGEN: dict[str, str] = {
    "Rotavirus": "not in PATHOGEN_RULES and never collected — no row can match",
    "Toxoplasma": "not in PATHOGEN_RULES and never collected — no row can match",
    "Trichinella": "not in PATHOGEN_RULES and never collected — no row can match",
    "Cryptosporidium": "not in PATHOGEN_RULES and never collected — no row can match",
    "Undeclared allergen": (
        "allergen-only notices are blocked by pipeline/_publish_gate.py "
        "(scope blocks when hazard classes are a subset of {allergen, "
        "fermentation}), so they never reach recalls.json"),
    "Chemical contaminant": "split into Heavy metals / Pesticide / Industrial",
    "Physical hazard": "renamed Foreign material / physical hazard",
    "Ochratoxin A": "register writes both 'Ochratoxin' and 'Ochratoxin A'; "
                    "the term is now 'Ochratoxin', which matches both",
    "Marine biotoxins": "renamed Marine / shellfish biotoxins",
    "Staphylococcus aureus": "renamed Staphylococcus aureus / enterotoxin — "
                             "the register mostly writes the toxin, not the organism",
}
# "Bacillus cereus / Cereulide" changed only in case. Term lookup is
# case-insensitive on both sides, so nothing is retired and nothing is aliased.

# Legacy subscriber rules that must keep working. Maps the old stored string to
# the new term whose tokens should be used.
PATHOGEN_LEGACY: dict[str, str] = {
    "ochratoxin a": "Ochratoxin",
    "marine biotoxins": "Marine / shellfish biotoxins",
    "staphylococcus aureus": "Staphylococcus aureus / enterotoxin",
    "bacillus cereus / cereulide": "Bacillus cereus / cereulide",
    "chemical contaminant": "Industrial chemical contaminant",
    "physical hazard": "Foreign material / physical hazard",
}

# --------------------------------------------------------------------------
# Product category
# --------------------------------------------------------------------------
# Free-text, multilingual product fields (fr/pl/it/es/de all occur). Tokens are
# deliberately plain nouns; the word-boundary + plural rule does the rest.
# Coverage 2026-09-14: 1,368 of 1,693 rows fall into at least one category
# (80.8%). The remainder are lot references and regional cheese names that no
# category list can reach — a product filter is a narrowing tool, not a census.

PRODUCT: dict[str, list[str]] = {
    "Dairy — raw milk": ["raw milk", "lait cru", "leche cruda", "latte crudo",
                         "rohmilch", "mleko surowe", "unpasteurised",
                         "unpasteurized"],
    "Dairy — cheese": ["cheese", "fromage", "queso", "formaggio", "käse",
                       "kaese", "brie", "camembert", "mozzarella", "gorgonzola",
                       "roquefort", "feta", "halloumi", "raclette", "reblochon",
                       "tomme", "morbier", "comté"],
    "Dairy — other": ["milk", "lait", "leche", "latte", "milch", "yoghurt",
                      "yogurt", "butter", "beurre", "cream", "crème",
                      "ice cream", "glace"],
    "Meat — poultry": ["poultry", "chicken", "turkey meat", "duck", "volaille",
                       "poulet", "drobiowym", "drób", "pollo", "geflügel"],
    "Meat — beef": ["beef", "bœuf", "boeuf", "veal", "steak", "manzo", "rind"],
    "Meat — pork": ["pork", "porc", "ham", "jambon", "bacon", "lardon",
                    "salami", "sausage", "saucisse", "wurst", "prosciutto",
                    "guanciale", "pancetta", "chorizo"],
    "Meat — cooked / ready-to-eat": ["ready-to-eat", "cooked meat",
                                     "charcuterie", "deli meat", "pâté",
                                     "rillettes", "foie gras"],
    "Seafood — fin-fish": ["fish", "poisson", "salmon", "saumon", "tuna",
                           "thon", "mackerel", "sardine", "anchovy", "trout",
                           "truite"],
    "Seafood — shellfish / molluscs": ["oyster", "huître", "huitre", "mussel",
                                       "moule", "clam", "scallop", "shellfish",
                                       "coquillage", "crab", "shrimp", "prawn",
                                       "crevette", "lobster"],
    "Seafood — smoked / cured": ["smoked fish", "saumon fumé", "smoked salmon",
                                 "gravlax", "hot-smoked", "cold-smoked",
                                 "fumé"],
    "Eggs & egg products": ["egg", "œuf", "oeuf", "huevo", "uova", "jaja"],
    "Fresh produce — leafy greens": ["lettuce", "spinach", "salad", "salade",
                                     "rocket", "arugula", "kale", "leafy"],
    "Fresh produce — sprouts": ["sprout", "germe", "alfalfa"],
    "Fresh produce — berries": ["berry", "berries", "strawberry", "raspberry",
                                "blueberry", "fraise", "framboise"],
    "Fresh produce — melons": ["melon", "watermelon", "cantaloupe", "pastèque"],
    "Fresh produce — herbs": ["parsley", "persil", "coriander", "cilantro",
                              "basil", "basilic", "mint", "herb"],
    "Fresh produce — other": ["vegetable", "légume", "legume", "tomato",
                              "cucumber", "carrot", "onion", "pepper", "fruit",
                              "apple", "pomme"],
    "Dried fruit / nuts": ["dried fig", "fig", "raisin", "dried date",
                           "apricot", "prune", "nut", "walnut", "almond",
                           "pistachio", "peanut", "cashew", "hazelnut", "noix",
                           "amande", "arachide"],
    "Seeds & grains": ["seed", "grain", "cereal", "wheat", "maize", "corn",
                       "rice", "oat", "barley", "flour", "farine", "sesame",
                       "quinoa"],
    "Spices & seasonings": ["spice", "épice", "epice", "paprika", "cumin",
                            "turmeric", "curry", "seasoning", "cinnamon",
                            "nutmeg"],
    "Bakery & confectionery": ["bread", "pain", "pastry", "cake", "gâteau",
                               "biscuit", "cookie", "chocolate", "chocolat",
                               "candy", "sweets", "bakery", "boulangerie"],
    "Infant formula & baby food": ["infant formula", "baby food",
                                   "follow-on formula", "lait infantile",
                                   "babynahrung", "infant cereal"],
    "Beverages": ["juice", "soft drink", "bottled water", "eau minérale",
                  "beer", "bière", "wine", "tea", "thé", "coffee", "café"],
    "Canned / jarred / vacuum-packed": ["canned", "conserve", "jarred",
                                        "vacuum-packed", "sous-vide",
                                        "sous vide", "low-acid", "bocal"],
    "Ready meals / sandwiches / salads": ["ready meal", "ready-to-eat meal",
                                          "sandwich", "wrap", "prepared salad",
                                          "plat préparé", "soup", "soupe",
                                          "broth"],
    "Sauces, condiments & dressings": ["sauce", "condiment", "dressing",
                                       "mayonnaise", "pesto", "hummus",
                                       "houmous", "tahini"],
    "Dietary supplements": ["supplement", "complément", "vitamin", "capsule",
                            "food supplement"],
    "Ingredients / raw materials": ["ingredient", "raw material", "additive",
                                    "matière première"],
}

# "Pet food" was offered and has never matched a row — the scrapers do not
# ingest companion-animal recalls. Removed rather than left to fire never.
RETIRED_PRODUCT: dict[str, str] = {
    "Pet food (human-adjacent recalls)": "no scraper ingests pet-food notices",
}

# --------------------------------------------------------------------------
# Country
# --------------------------------------------------------------------------
# Exactly the values the register writes, so the match is an equality test in
# the normal case. Generated from docs/data/recalls.json; the test regenerates
# and compares, so a new source country shows up as a failing test rather than
# a filter that silently never fires.

COUNTRY: list[str] = [
    "Afghanistan",
    # Albania entered the register on 2026-10-26 — RASFF notification,
    # aflatoxins (aflatoxin B1 and total) in dried figs of Albanian origin,
    # published to Recalls on 2026-10-27. No offered word reached it, so a
    # subscriber watching that origin would not have been alerted. Found by
    # test_alert_vocab.py::test_every_register_country_is_offered — the same
    # gap this test caught for Russia on 2026-10-02 and Iceland on 2026-10-14.
    "Albania",
    # Algeria entered the register on 2026-12-22 — RASFF notification
    # 895384, ochratoxin A above the maximum content in branched dates of
    # Algerian origin, published to Recalls the same week, and RappelConso
    # fiche 24466 of 2026-12-23 recalls "dattes d'algerie 1kg cat 1" for
    # the same hazard. No offered word reached either, so a subscriber
    # watching that origin would not have been alerted. Found by
    # test_alert_vocab.py::test_every_register_country_is_offered, as
    # Russia was on 2026-10-02, Iceland on 2026-10-14 and Albania on
    # 2026-10-26.
    "Algeria",
    "Argentina", "Australia", "Austria", "Azerbaijan",
    "Belgium", "Bolivia", "Bosnia and Herzegovina", "Botswana", "Brazil",
    "Bulgaria", "Canada", "Chile", "China", "Colombia", "Croatia", "Cyprus",
    "Czechia", "Denmark", "Ecuador", "Egypt", "Estonia", "Ethiopia",
    "Finland", "France", "Georgia", "Germany", "Greece", "Hong Kong",
    "Hungary",
    # Iceland entered the register on 2026-10-14 — MAST (IS) notice
    # "salmonella-i-kryddi", Salmonella in Timur berry (Zanthoxylum
    # armatum) from Nepal, recalled by Lifa ehf. The row had been sitting
    # in Pending passing the full publish gate since 2026-10-13, so the
    # next hourly merge would have published it either way; no offered
    # word reached it. Found by
    # test_alert_vocab.py::test_every_register_country_is_offered — the
    # same gap this test caught for Russia on 2026-10-02.
    "Iceland",
    "India", "Indonesia", "Iran", "Ireland", "Italy", "Japan",
    "Kenya", "Korea, South", "Kosovo", "Latvia", "Lebanon", "Lithuania",
    # Luxembourg entered the register on 2026-11-19 — RASFF notification
    # 887650, Salmonella in cordon rouge of Luxembourg origin, notified by
    # Luxembourg, published to Recalls that day. No offered word reached
    # it. Found by
    # test_alert_vocab.py::test_every_register_country_is_offered — the
    # same gap this test caught for Russia on 2026-10-02, Iceland on
    # 2026-10-14, Albania on 2026-10-26 and Saudi Arabia on 2026-10-29.
    "Luxembourg",
    "Madagascar",
    "Malawi", "Mexico",
    # Moldova entered the register on 2026-11-21 — ANSA (MD) product-recall
    # notice, Salmonella in food products, dated 2026-11-19. Moldova's
    # collector is new enough that no offered word had caught up.
    "Moldova",
    # Mozambique entered the register on 2026-12-11 — RASFF notification,
    # Salmonella spp. in black sesame seed of Mozambican origin, notified by
    # Poland and published to Recalls the same day. No offered word reached
    # it, so a subscriber watching that origin would not have been alerted.
    # Found by test_alert_vocab.py::test_every_register_country_is_offered,
    # the same gap this test caught for Russia (2026-10-02), Iceland
    # (2026-10-14), Albania (2026-10-26) and Moldova (2026-11-21).
    "Mozambique",
    "Morocco", "Nepal", "Netherlands", "New Zealand",
    "Nicaragua", "Nigeria", "Norway", "Pakistan", "Panama", "Peru",
    "Philippines", "Poland", "Portugal", "Romania",
    # Russia entered the register on 2026-10-02 (RASFF 876273, Salmonella
    # Hadar in ground coriander, origin Russia, notified by Latvia) and no
    # offered word reached it, so a subscriber watching that origin would
    # never have been alerted. Found by
    # test_alert_vocab.py::test_every_register_country_is_offered.
    "Russia",
    "Rwanda",
    # Saudi Arabia entered the register on 2026-10-29 — SFDA warning 19788,
    # potential glass fragments in eleven batches of Arla Protein Pudding
    # from Denmark, published 27/10/2026 and promoted to Recalls that
    # morning once the warning page was read. No offered word reached it.
    # Found by test_alert_vocab.py::test_every_register_country_is_offered,
    # the same gap this test caught for Russia on 2026-10-02, Iceland on
    # 2026-10-14 and Albania on 2026-10-26.
    "Saudi Arabia",
    "Serbia",
    "Singapore", "Slovakia", "Slovenia", "South Africa", "Spain", "Sri Lanka",
    "Sweden", "Switzerland", "Syria", "Taiwan", "Thailand", "Turkey",
    # Togo entered the register on 2026-11-20 — RASFF notification 881688,
    # aflatoxins in groundnut flour of Togolese origin, notified by
    # Belgium. No offered word reached it.
    "Togo",
    "Uganda", "Ukraine", "United Arab Emirates", "United Kingdom",
    "United States", "Uruguay", "Uzbekistan", "Vietnam",
    "EU-wide / multi-country",
]

# Spellings a subscriber may already have stored, or may reasonably type,
# mapped to the substrings that find the register's own spelling.
COUNTRY_ALIASES: dict[str, list[str]] = {
    "Czechia": ["czechia", "czech republic"],
    "Korea, South": ["korea, south", "south korea", "republic of korea"],
    "Turkey": ["turkey", "türkiye", "turkiye"],
    "United Kingdom": ["united kingdom", "great britain",
                       "northern ireland"],
    "United States": ["united states", "u.s.a"],
    "EU-wide / multi-country": ["european union", "multiple eu", "eu/eea",
                                "comesa", "eu-wide"],
}

CATEGORIES = ("pathogen", "product", "country", "brand")


# --------------------------------------------------------------------------
# The matching rule — mirrored exactly in AftsAlertVocab.gs
# --------------------------------------------------------------------------

def token_pattern(token: str) -> str:
    """Regex source for one vocabulary token: word-boundaried, plural-tolerant."""
    pat = re.escape(token)
    if re.match(r"\w", token):
        pat = r"\b" + pat
    if re.search(r"\w$", token):
        pat = pat + r"s?\b"
    return pat


def _tokens_for(category: str, term: str) -> list[str]:
    key = (term or "").strip()
    low = key.lower()
    if category == "pathogen":
        for name, toks in PATHOGEN.items():
            if name.lower() == low:
                return toks
        mapped = PATHOGEN_LEGACY.get(low)
        if mapped:
            return PATHOGEN[mapped]
        return [low] if low else []
    if category == "product":
        for name, toks in PRODUCT.items():
            if name.lower() == low:
                return toks
        return [low] if low else []
    if category == "country":
        for name, toks in COUNTRY_ALIASES.items():
            if name.lower() == low:
                return toks
        return [low] if low else []
    return [low] if low else []


def _haystack(category: str, row: dict) -> str:
    if category == "pathogen":
        return str(row.get("Pathogen") or "")
    if category == "product":
        return str(row.get("Product") or "") + " " + str(row.get("Reason") or "")
    if category == "country":
        return str(row.get("Country") or "")
    if category == "brand":
        return str(row.get("Brand") or "") + " " + str(row.get("Company") or "")
    return ""


def matches(row: dict, category: str, term: str) -> bool:
    """True when `row` satisfies the subscriber rule (`category`, `term`).

    Free-text categories (brand, and any term not in the vocabulary) fall back
    to a word-boundaried search for the term as written — never to a split.
    """
    toks = _tokens_for(category, term)
    if not toks:
        return False
    hay = _haystack(category, row)
    if not hay.strip():
        return False
    return any(re.search(token_pattern(t), hay, re.I) for t in toks)
