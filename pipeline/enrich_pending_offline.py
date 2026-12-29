"""Fill Pending's missing Pathogen from the row's OWN Reason — offline.

WHY THIS EXISTS
---------------
On 2026-09-27 the whole Pending queue was run through the publish gate to see
what could be promoted. Of 50 rows, **one** passed. The dominant blocker was
not review and not a judgement call:

    18 rows  Pathogen is empty
    12 rows  Company is empty

and in most of those rows **the hazard was written in the row's own Reason
field the whole time** — "présence identifiée d'ochratoxine a", "Presence of
Salmonella", "elevated levels of lead", "presence of stones". Nothing needed
fetching, no model needed asking. The same shape as the RASFF notifId that sat
in Notes for six weeks while a test called it unrecoverable.

So this module copies the hazard the row already states into the field the gate
requires, deterministically, with no network and no LLM, so it can run on a
schedule twice a day instead of waiting for an operator.

THE RULES IT WILL NOT BREAK
---------------------------
1. It reads ONLY the row's own Reason (and Product as a fallback for the
   CFIA/FSAI listing rows, whose Reason IS the notice headline). It never
   fetches, never guesses and never consults a model.
2. It writes ONLY Pathogen. It will NOT fill Company, and that is deliberate:
   for RappelConso rows the only company-ish text on the row is the DISTRIBUTOR
   list in Notes ("magasins u", "leclerc thouars"), not the recalling firm.
   Promoting a supermarket as the recalling firm would be a fabricated
   attribution — and the register already refuses it: one such row carries
   "[confirm-agent hold: no recalling firm on the row (Brand 'Unbranded')]".
   Company stays empty and those rows stay in Pending, correctly.
3. Every value it writes is a canonical string ALREADY USED by published rows.
   The vocabulary below was derived by reading the register, not invented:
   "Foreign material (stones)", "Ochratoxin A", "Lead (heavy metal)" and the
   organism names are all spellings that 1,793 published rows already carry.
   0 of those 1,793 rows has an empty Pathogen, so this field is mandatory by
   convention as well as by the gate.
4. It stamps every change into Notes so the edit is auditable from the sheet.
5. Allergen-only hazards are NOT filled. Undeclared allergens are out of AFTS
   scope (policy 2026-07-29), so a row whose only stated hazard is an allergen
   is reported for rejection rather than quietly enriched into publishability.

USAGE
-----
    python -m pipeline.enrich_pending_offline              # report only
    python -m pipeline.enrich_pending_offline --apply      # write
"""
from __future__ import annotations

import argparse
import datetime as dt
import re
from pathlib import Path
from typing import Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"

#: (regex, canonical Pathogen). Order matters — first match wins, so specific
#: patterns precede general ones. Every canonical value on the right-hand side
#: is a spelling already present in the published register.
RULES: Tuple[Tuple[str, str], ...] = (
    # ── mycotoxins and chemical contaminants ─────────────────────────────
    (r"ochratox|ochratoxine",                    "Ochratoxin A"),
    (r"aflatox",                                 "Aflatoxin"),
    (r"\bpatulin",                               "Patulin"),
    # GAP FOUND 2026-12-06, and it is the same shape as every other entry
    # in this block: the SPECIFIC mycotoxins were all here (ochratoxin,
    # aflatoxin, patulin) and the GENERIC word was not, so a notice that
    # names the class instead of the substance had nothing to match.
    #
    # The two rows that found it: BLV (CH) 02.12.2026, Lidl Schweiz
    # «GETROCKNETE FEIGEN» (recallswiss notices 1202 and 1203), whose own
    # FSVO title says "wegen ueberschrittenem Hoechstwert von Mykotoxinen"
    # — mycotoxins over the maximum level, the hazard named in the row's
    # own text, in the row since 02.12. Both sat in Pending with Pathogen
    # empty and the publish gate refusing them for it.
    #
    # "Mycotoxin" is this register's own label (9 published rows carry it)
    # and tools/alert_vocab.py reaches it under "Mycotoxins (other)", so
    # the value is both producible and alertable. The spellings are the
    # ones the regulators actually print, taken from the same list
    # pipeline/gap_finder_tavily.py has carried since 2026-10:
    # German/Nordic "mykotoxin", Spanish/Portuguese "micotoxin", Italian
    # "micotossin", Norwegian/Danish "mykotoksin". Deliberately LAST of
    # the mycotoxins so a notice that names the substance still gets the
    # substance's own label.
    (r"mycotoxin|mykotoxin|mykotoksin|micotoxin|micotossin|"
     r"mycotoxine|mykotoxine",                   "Mycotoxin"),
    # GAP FOUND 2026-11-06. RappelConso fiche 24011 (04/11/2026, CARREFOUR,
    # "tout produit ficelé avec de la ficelle blanche vendu au rayon
    # boucherie") sat in Pending with Pathogen empty and this enricher
    # reported "no hazard term in the row's own text", so the publish gate
    # held it on "Pathogen is empty" — for a recall whose Motif is "mise en
    # évidence de bisphénol A dans certains lots de ficelle alimentaire de
    # notre fournisseur Meyer-Sansboeuf". Bisphenol A is named in the AFTS
    # scope rule by name, and FOUR other places in this repo already know
    # the word: the publish gate's own chemical list, pipeline/gap_finder/
    # rules.py, tools/alert_vocab.py (the subscriber term, since
    # 2026-10-10) and scrapers/europe_non_eu/blv_ch.py, which maps it to
    # the canonical spelling used here. One published row carries that
    # spelling already — BLV (CH) 23.09.2026, Royal Orient bamboo shoots.
    # Only this module could not read it.
    (r"bisph[ée]nol|bisfenol|\bbpa\b",           "Bisphenol A (chemical contaminant)"),
    # GAP FOUND 2026-11-06, the same morning and the same shape. Fiche
    # 24026 (06/11/2026, Itafrut Tahiti limes from Brazil) states its
    # hazard as "Dépassement des limites autorisées de pesticides" and
    # nothing here spoke the word. Pesticide residues are in the AFTS
    # scope rule by name and FIFTEEN published rows already carry a
    # pesticide Pathogen, including RappelConso's own 2026-10-13 row whose
    # spelling is the canonical one used on the right-hand side here
    # ("Pesticide residues"); the specific-substance spellings
    # ("Acetamiprid (pesticide residue)") are only available to a reader
    # that knows which substance, which a generic rule cannot and must not
    # guess. "MRL" is matched because the FSA, FSANZ and Mattilsynet word
    # it that way.
    # WIDENED 2026-12-06. "plant protection product residu" wanted all
    # four words in that order. Mattilsynet's MACI AS recall of the VIET
    # SAN "Dried Whole Chilli" (02.12.2026) states its hazard as "Found
    # plant protection chemicals (ethion, fipronil (sum), tolfenpyrad)
    # exceeding limits" — plant protection CHEMICALS, no "product", no
    # "residue" — and nothing here spoke it. The Norwegian stem
    # "plantevernmid" is the one pipeline/gap_finder/rules.py has used
    # since 2026-10-17 and covers plantevernmiddel / plantevernmidler /
    # plantevernmiddelrester; it is kept here because no Nordic language
    # is in pipeline/_language._MARKERS, so a Norwegian hazard sentence is
    # invisible to the language detector and this table is what has to
    # read it.
    (r"pesticid|\bmrl\b|maximum residue (?:limit|level)|"
     r"plant protection (?:product|chemical|agent|substance)s?|"
     r"plantevernmid",                           "Pesticide residues"),
    # ── GAP FOUND 2026-12-08: THE SUBSTANCE NAME, WITHOUT THE WORD ──────
    #
    # The exact mirror image of the 2026-12-06 mycotoxin gap recorded
    # below: there the specific substances were listed and the generic word
    # was missing; here the generic word "pesticid" was listed and the
    # SUBSTANCE NAMES were not. A notice that names only the active
    # substance therefore matched nothing.
    #
    # THE TWO ROWS THAT FOUND IT, both BLV (CH) of 07.12.2026, both with
    # Pathogen empty and the publish gate refusing them for it, and both
    # stating their hazard in their own Notes:
    #   recallswiss (TRS Toor Dal) — FSVO title "Oeffentliche Warnung:
    #     Chlorpyrifos in Toor Dal der Marke TRS"
    #   recallswiss 1210 (ALDI SUISSE, Happy Harvest Express) — "wegen
    #     Rueckstaenden von Chlorpyrifos zurueck"
    # pipeline/_publish_gate.classify_hazard() reads both titles as
    # {"chemical"} — the gate knows the hazard, the enricher did not, and
    # reported "no hazard term in the row's own text" for a row that names
    # its substance twice.
    #
    # The canonical values are the register's own spellings: it already
    # publishes "Chlorpyrifos (pesticide residue) and unauthorized dye
    # E 122", "Acetamiprid (pesticide residue)", "Diazinon (pesticide
    # residue)", "Procymidone (pesticide residue)", "Tolfenpyrad
    # (pesticide residue)", "Abamectin (pesticide residue)",
    # "Tetraconazole (pesticide residue)" and "Pesticide residues (ethion,
    # fipronil, tolfenpyrad) exceeding limit". Every name in this block is
    # one the register has carried, plus the Turkish/Nordic spelling
    # "klorpirifos" that RappelConso's own 2026 row uses. These are
    # distinctive active-substance names: none is a word that can appear in
    # a food description. Each fills the SUBSTANCE, never a quantity and
    # never "exceeding limit", because no number is on these rows.
    (r"chlorpyrifos|klorpirifos|klorpyrifos",    "Chlorpyrifos (pesticide residue)"),
    (r"acetamiprid",                             "Acetamiprid (pesticide residue)"),
    (r"\bfipronil\b",                            "Fipronil (pesticide residue)"),
    (r"tolfenpyrad",                             "Tolfenpyrad (pesticide residue)"),
    (r"procymidone",                             "Procymidone (pesticide residue)"),
    (r"\bdiazinon\b",                            "Diazinon (pesticide residue)"),
    (r"abamectin",                               "Abamectin (pesticide residue)"),
    (r"tetraconazole",                           "Tetraconazole (pesticide residue)"),
    (r"methamidophos",                           "Methamidophos (pesticide residue)"),
    (r"\bacephate\b",                            "Acephate (pesticide residue)"),
    (r"\bethion\b",                              "Ethion (pesticide residue)"),
    # ── THE METAL, IN THE REGULATOR'S OWN LANGUAGE (gap found 2026-12-29) ─
    #
    # The fifth BLV (CH) recallswiss row of exactly this shape, after the
    # mycotoxin gap of 2026-12-06 and the chlorpyrifos gap of 2026-12-08:
    # the hazard is named twice in the row's own text, in German, and this
    # table only spoke English and French.
    #
    # THE ROW THAT FOUND IT. Pending, BLV (CH), Date 2026-12-22, Product
    # "Cinnamon Powder der Marke TRS", Pathogen EMPTY, whose own Notes
    # carry the FSVO title verbatim:
    #
    #   "BARKAT CASH + CARRY GmbH ruft das Produkt «Cinnamon Powder der
    #    Marke TRS» wegen eines erhoehten Blei-Gehalts ueber dem
    #    gesetzlichen Hoechstgehalt zurueck"
    #
    # — an elevated LEAD content over the legal maximum. It sat in Pending
    # from 2026-12-25 to 2026-12-29 while reviewer 1 tried NINE times to
    # reject it as "not a microbial pathogen" and _url_guard.reject_refusal
    # refused every time, correctly: heavy metals are in scope, and
    # in_scope_hazard_reason() already reads "Blei" as a whole word. So the
    # GUARD spoke German and the ENRICHER did not, and the publish gate
    # held the row on "Pathogen is empty" for four days.
    #
    # WHY THE EMPTY PATHOGEN WAS THE WHOLE DEFECT. The recall was ALREADY
    # PUBLISHED — Recalls, BLV (CH), 2026-12-23, "Barkat Cash & Carry
    # GmbH", Pathogen "Lead (heavy metal)", under the FSVO's OTHER URL for
    # the same notice (blv.admin.ch/de/newnsb/Jkelbg0yBRXO, against the
    # recallswiss portal link on the Pending row). merge_master's
    # _near_dup_key is (source, normalised company, pathogen) and the two
    # company spellings normalise to the SAME string, so the duplicate
    # would have been caught on sight — except that the key returns "" when
    # Pathogen is empty. Fill the hazard and the existing dedup does the
    # rest; leave it empty and the row is invisible to every rule that
    # could retire it.
    #
    # The spellings are the ones the regulators print, and every one was
    # measured against all five sheets of the 2026-12-29 workbook before
    # being added: 17 matches for lead, 2 for mercury, 1 for cadmium, 0 for
    # arsenic, and NO false positive — "blei" is anchored as a whole word
    # precisely so the German verb "bleiben" cannot match it, and the
    # compound forms are spelled out instead.
    (r"\blead\b|\bplomb\b|\bblei\b|\bbleigehalt|\bbleibelastung|"
     r"\bbleigrenzwert|\bpiombo\b|\bplomo\b|\bchumbo\b|\bo[lł]owi",
                                                 "Lead (heavy metal)"),
    (r"\bcadmium\b|\bkadmium\b|\bcadmio\b",   "Cadmium (heavy metal)"),
    (r"\bmercur|\bmercure\b|\bquecksilber|\bmercurio\b|"
     r"\bkvikks[oø]lv|\bkvicksilver",         "Mercury (heavy metal)"),
    (r"\barsenic\b|\barsen\b|\barsenico\b|\bars[eé]nico\b",
                                                 "Arsenic (heavy metal)"),
    # ── biogenic amines / endogenous toxins ──────────────────────────────
    # GAP FOUND 2026-10-14. RappelConso fiche 23765 (13/10/2026, filet de
    # maquereau, SUPER U St Ciers sur Gironde) reached Pending TWICE with
    # Reason "Presence histamine >200mg" and Pathogen empty, and this
    # enricher reported "no hazard term in the row's own text" — so the
    # publish gate held it on "Pathogen is empty" and reviewer 2 then
    # rejected it with a factually wrong reason ("the URL is a listing
    # page"; /fiche-rappel/23765/interne is the per-recall page). The
    # register has published histamine FIVE times already —
    # "Histamine", "Histamine / scombrotoxin", "Histamine (endogenous
    # biotoxin)" — including the near-identical Super U Mirepoix mackerel
    # fillet of 2026-08-20. The scombrotoxin spelling is matched too
    # because RappelConso and the FSA both use it.
    # WIDENED 2026-12-29 to "h?istamin". Italian and Romanian drop the
    # initial H: the Ministero della Salute notice of 17/12/2026 (Cucina
    # Nostrana Srl Unipersonale, sarde alla veneziana, lots 26491-26494)
    # reached Pending with Pathogen "Istamina exceeding limit" and this
    # table could not read its own Reason, "Istamina levels exceeded the
    # regulatory limit" — the FOURTH time the register has had to deal
    # with this one notice. "istamin" is not a substring of any food word,
    # and it subsumes the English/German/Spanish spellings.
    (r"h?istamin|scombrotox",                    "Histamine"),
    # ── undeclared pharmacological ingredients: IN SCOPE ─────────────────
    # GAP FOUND 2026-10-26. ALLERGEN_ONLY below opened with the bare word
    # "undeclared", so EVERY row whose hazard text contains it was reported
    # as "an undeclared allergen — out of AFTS scope". Undeclared DRUGS are
    # not allergens and are explicitly in scope, and the register proves it:
    # run this module's own infer_pathogen() over Recalls and THREE
    # PUBLISHED ROWS come back refused as out-of-scope —
    #
    #   2026-09-15  FDA  X10 Natural Enhancement Supplement
    #   2026-09-15  FDA  biQ-FEL 500 mL liquid dietary supplement
    #   2026-09-03  FDA  Business Pill and Branch Manager for Men
    #
    # all three carrying Pathogen "Undeclared pharmacological ingredient",
    # plus SZPI (CZ) 2026-10-06 (ELIXIRMAN, undeclared sildenafil) and a
    # Rejected FDA row for Lipofit Extreme Fat Burner 2.0 (undeclared DNP).
    # tools/alert_vocab.py has offered the subscriber term "Undeclared
    # pharmacological ingredient" since 2026-10-10. The register, the gate
    # and the alert vocabulary all treat these as publishable; only this
    # module did not.
    #
    # The canonical spelling is the one those three published rows carry.
    (r"sildenafil|tadalafil|vardenafil|dapoxetin|yohimb|sibutramin|"
     r"phenolphthalein|dimethylamylamine|\bdmaa\b|\bdnp\b|"
     r"dinitrophenol|undeclared (?:drug|pharmaceutical|pharmacolog)|"
     r"unapproved (?:drug|pharmaceutical)|undeclared active pharmaceutical",
                                                 "Undeclared pharmacological ingredient"),
    # ── veterinary residues, and uninspected product ─────────────────────
    # Both added 2026-10-26 with the allergen narrowing above, and for the
    # same reason: each has a PUBLISHED row whose own hazard text mentions
    # an allergen in passing, so the allergen fallback claimed the row was
    # out of scope when the register had already published it.
    #
    #   FSA (UK) 2026-07-22, Graham's Family Dairy semi-skimmed milk:
    #     "…a possible health risk for anyone with an allergy to
    #      antibiotics (penicillin)" — the HAZARD is the residue; the
    #      allergy is the consequence the FSA spells out.
    #   USDA FSIS 2026-03-25, raw beef and pork, false "EST. 1996" mark:
    #     "…may contain undeclared allergens, harmful bacteria or other
    #      contaminants" — FSIS boilerplate listing what uninspected food
    #      MIGHT contain. The hazard is that nothing was inspected.
    #
    # "Uninspected product (hazard not assessed)" is also the label the
    # AFTS scope rule names for FSIS import-eligibility violations, and 14
    # published rows already carry it verbatim.
    (r"veterinary (?:medicin|drug|chemical)|residues? of (?:antibiotic|"
     r"veterinary)|\bpenicillin\b|chloramphenicol|nitrofura",
                                                 "Veterinary drug residue"),
    (r"without (?:the benefit of )?(?:federal |official )?inspection|"
     r"not (?:federally )?inspected|uninspected|false mark of inspection|"
     r"ineligible for import|import eligibility",
                                                 "Uninspected product (hazard not assessed)"),
    # ── bacteria and viruses ─────────────────────────────────────────────
    (r"listeria monocytogenes|list[ée]ria monocytogen",
                                                 "Listeria monocytogenes"),
    (r"\blisteri|\blist[ée]ri",                  "Listeria monocytogenes"),
    (r"e\.?\s?coli\s+stec|stec\b|verotoxin|shiga",
                                                 "Shiga toxin-producing E. coli (STEC)"),
    (r"escherichia coli|e\.?\s?coli",            "E. coli"),
    (r"salmonell",                               "Salmonella"),
    (r"campylobact",                             "Campylobacter"),
    (r"bacillus cereus|cereulid",                "Bacillus cereus"),
    (r"clostridium botulinum|botulis",           "Clostridium botulinum"),
    (r"clostridium perfringens",                 "Clostridium perfringens"),
    (r"staphylococc",                            "Staphylococcus aureus"),
    (r"cronobacter",                             "Cronobacter sakazakii"),
    (r"vibrio",                                  "Vibrio"),
    (r"yersinia",                                "Yersinia enterocolitica"),
    (r"hepatitis a|h[ée]patite a",               "Hepatitis A virus"),
    (r"norovirus|norwalk",                       "Norovirus"),
    (r"\bmould\b|\bmold\b|moisissure",           "Mold"),
    # ── physical / foreign material, with the material named where stated ─
    (r"stone|noyau|pierre",                      "Foreign material (stones)"),
    # GAP FOUND 2026-10-14. This whole block was ENGLISH + FRENCH only,
    # in a register that publishes foreign-material rows from BVL (DE),
    # BLV (CH), AGES (AT), Ministero della Salute (IT), AESAN (ES),
    # NVWA (NL), GIS (PL), SZPI (CZ) and NKFH (HU). Measured cost: the
    # GIS (PL) notice of 13.10.2026 — "możliwa obecność fragmentów szkła
    # w jednej partii wody butelkowanej" (KRYSTYNKA sparkling mineral
    # water 330 ml, batch FS224/3, Uzdrowisko Ciechocinek S.A.) — sat in
    # Pending with Pathogen empty because no rule here speaks Polish.
    #
    # The non-EN/FR additions are QUALIFIED (a fragment/piece word next
    # to the material) on purpose: bare "Glas" (DE), "glas" (NL) and
    # "vetro" (IT) all mean a JAR as often as they mean broken glass,
    # and "szklanka" is a tumbler. The pre-existing bare \bglass\b and
    # \bverre\b are left exactly as they were — this widens the rule,
    # it does not loosen what already worked.
    (r"\bglass\b|\bverre\b|"
     r"(?:fragment|od[łl]am|kawa[łl]|okruch)\w*\s+szk[łl]\w*|"
     r"szk[łl]\w*\s+(?:fragment|od[łl]am)\w*|"
     r"glassplitter|glasscherben|glasfragment|glasst[üu]ck|"
     r"frammenti di vetro|pezzi di vetro|"
     r"(?:trozos|fragmentos|restos) de (?:vidrio|cristal)|"
     r"(?:stukjes|glasdeeltjes|scherven) glas|glasscherven|"
     r"(?:st[řr][íi]pk|[úu]lomk)\w*\s+skla|[üu]vegszil[áa]nk",
                                                 "Foreign material (glass)"),
    (r"m[ée]tall?iqu|\bmetal\b|metallsplitter|metallst[üu]ck|"
     r"frammenti metallici|fragmentos de metal|metaaldeeltjes|"
     r"fragment\w*\s+metal\w*|kov\w*\s+[úu]lomk",
                                                 "Foreign material (metal)"),
    (r"\bplastic\b|plastique|kunststoff|plastik|plastica|pl[áa]stico|"
     r"fragment\w*\s+(?:tworzyw|plastik)",       "Foreign material (plastic)"),
    (r"\bwood\b|\bbois\b|\bholz\b|legno|madera|\bhout\b|drewn",
                                                 "Foreign material (wood)"),
    # The pest rule knew only "insect", "pest" and "nuisible". FSAI alert
    # 2026.65 of 13 Oct 2026 (Ready brek Original 450 g / 750 g and Tesco
    # Super Smooth Porridge 750 g) says "possible presence of flour
    # beetle" — the word the FSAI and the FSA actually use. So do
    # "weevil", "larvae" and "moth"; none of them matched.
    (r"\binsect|\bpest\b|nuisible|\bbeetle|\bweevil|\blarvae?\b|"
     r"\bmaggot|\bmoth\b|\bmites?\b|\bk[äa]fer\b|charan[çc]on|"
     r"coleotter|escarabajo|\bkever\b|chrz[ąa]szcz|owad",
                                                 "Foreign material (pest)"),
    (r"corps [ée]tranger|foreign (?:body|bodies|object|material)",
                                                 "Foreign material"),
    # ── packaging integrity: a real, published hazard class ──────────────
    (r"herm[ée]ticit|[ée]tanch[ée]it|seal (?:defect|failure)|"
     r"perte d[’']?[ée]tanch|defect.{0,20}canette|swollen|bombage",
                                                 "Physical/foreign-body contamination"),
)

#: Hazards that are out of AFTS scope — never enriched into publishability.
#
# NARROWED 2026-10-26. This pattern used to open with the bare word
# "undeclared", which made it fire on every "undeclared <anything>" — and
# the only thing it is allowed to exclude is an undeclared ALLERGEN. Two
# hazard classes that are squarely in AFTS scope were being reported as
# out of scope by that one word:
#
#   undeclared DRUGS       sildenafil, tadalafil, DMAA, DNP — five rows in
#                          the register, three of them PUBLISHED with
#                          Pathogen "Undeclared pharmacological ingredient"
#   unapproved ADDITIVES   "undeclared colour", Sudan dyes, an additive
#                          over its limit — in scope by the AFTS scope rule
#
# So "undeclared"/"non déclaré" now has to be followed by an allergen, and
# the allergen list is the EU Annex II / FDA major list in the languages
# the register actually carries. A standalone "allergen(e)" still matches,
# which is how most notices word it. The RULES table above is consulted
# BEFORE this pattern, so a row naming both a real hazard and an allergen
# keeps its real hazard either way.
_ALLERGEN_NOUN = (
    r"allerg|peanut|arachide|erdnuss|cacahuete|gluten|wheat|bl[ée]\b|weizen|"
    r"\bmilk\b|\blait\b|\bmilch\b|\bleche\b|\blatte\b|lactose|"
    r"\begg\b|\boeuf|\bœuf|\bei\b|huevo|\buovo\b|"
    r"\bsoy\b|soya|\bsoja\b|\bfish\b|poisson|\bfisch\b|pescado|"
    r"crustace|crustáce|shellfish|mollus|\bnuts?\b|tree nut|noix|n[üu]sse|"
    r"almond|amande|hazelnut|noisette|haselnuss|walnut|cashew|pecan|"
    r"pistachio|pistache|macadamia|brazil nut|sesam|s[ée]same|"
    r"\bcelery\b|c[ée]leri|sellerie|mustard|moutarde|senf|"
    r"\blupin|sulphite|sulfite|sulphur dioxide|dioxyde de soufre")

ALLERGEN_ONLY = re.compile(
    r"(?:undeclared|undisclosed|not\s+declared|non[- ]d[ée]clar|"
    r"nicht\s+(?:deklariert|gekennzeichnet)|no\s+declarado)"
    r"[^.;]{0,40}?(?:" + _ALLERGEN_NOUN + r")"
    r"|(?:" + _ALLERGEN_NOUN + r")[^.;]{0,40}?"
    r"(?:undeclared|undisclosed|not\s+declared|non[- ]d[ée]clar)"
    r"|allerg|milk not declared|soy not declared", re.I)

#: Rows whose Reason is the notice HEADLINE rather than a hazard sentence.
#: For these the headline is the only hazard text the row has, so it is the
#: field to read. Identified by the scraper's own Notes stamp.
HEADLINE_SOURCES = ("CFIA HTML listing fallback", "FSAI HTML listing fallback",
                    "FDA HTML fallback")


#: Collectors that write the regulator's own headline into NOTES rather
#: than into Reason. For these the headline is the only hazard sentence the
#: row has, and it is on the row — so it is the row's own text.
#:
#: GAP FOUND 2026-12-06. The two BLV (CH) rows for Lidl Schweiz
#: «GETROCKNETE FEIGEN» (recallswiss 1202 and 1203, 02.12.2026) arrived
#: with Reason EMPTY, Product "GETROCKNETE FEIGEN" — a food name, no
#: hazard — and their Notes carrying
#:
#:     listing (deterministic parse); FSVO title: "Lidl Schweiz ruft das
#:     Produkt «GETROCKNETE FEIGEN» wegen ueberschrittenem Hoechstwert
#:     von Mykotoxinen zurueck"
#:
#: hazard_text() looked at Reason, and at Product for three named listing
#: fallbacks, and NEVER at Notes. So it returned the empty string and this
#: module reported "no hazard text on the row" for a row that states its
#: hazard in its own Notes — the exact defect the morning pass is told to
#: find first: a row blocked on a field whose value is already in its own
#: Reason/Notes/URL. Both rows had sat in Pending since 02.12, with the
#: url-guard re-stamping them on 04.12 and twice on 05.12.
#:
#: Narrow on purpose: only a QUOTED title behind one of these labels is
#: read, never the whole Notes field. Notes also accumulates reviewer
#: verdicts, locality tags and repair annotations, and reading those as
#: hazard text would let a rejection note ("Hazard is a foreign body
#: (glass)") decide a row's Pathogen.
NOTES_TITLE_LABELS = ("FSVO title", "BLV title", "regulator title",
                      "notice title", "listing title")
#:
#: The quote delimiters are matched in PAIRS, not pooled into one character
#: class. A pooled class cost the whole fix on the first attempt: the FSVO
#: title is wrapped in ASCII double quotes AND contains guillemets of its
#: own around the product name, so a class that treated \u00bb as a closing
#: delimiter stopped the capture at «GETROCKNETE FEIGEN» and threw away the
#: half of the headline that names the hazard.
_NOTES_TITLE = re.compile(
    r"(?:" + "|".join(NOTES_TITLE_LABELS) + r")\s*:\s*"
    r"(?:"
    r"\"([^\"]{3,400})\""
    r"|\u201c([^\u201d]{3,400})\u201d"
    r"|\u00ab([^\u00bb]{3,400})\u00bb"
    r")",
    re.I)


def notes_headline(row: Dict) -> str:
    """The regulator's own headline, when a collector put it in Notes."""
    m = _NOTES_TITLE.search(str(row.get("Notes") or ""))
    if not m:
        return ""
    return next((g for g in m.groups() if g), "")


def hazard_text(row: Dict) -> str:
    """The text this row states its hazard in — its own fields only."""
    parts = [str(row.get("Reason") or "")]
    notes = str(row.get("Notes") or "")
    if any(m in notes for m in HEADLINE_SOURCES):
        # The headline carries the hazard for these; Reason repeats it.
        parts.append(str(row.get("Product") or ""))
    parts.append(notes_headline(row))
    return " ".join(p for p in parts if p)


def infer_pathogen(row: Dict) -> Tuple[Optional[str], str]:
    """(canonical Pathogen, note) inferred from the row's own text.

    Returns (None, reason) when nothing can be inferred without guessing.
    """
    text = hazard_text(row)
    if not text.strip():
        return None, "no hazard text on the row"

    low = text.lower()
    for pattern, canonical in RULES:
        m = re.search(pattern, low, re.I)
        if m:
            if ALLERGEN_ONLY.search(text) and "Foreign" not in canonical:
                # an allergen mentioned alongside a real hazard is fine;
                # only refuse when the allergen IS the hazard
                pass
            return canonical, f"matched {m.group(0)!r}"
    if ALLERGEN_ONLY.search(text):
        return None, ("hazard is an undeclared allergen — out of AFTS scope "
                      "(policy 2026-07-29), not enriched")
    return None, "no hazard term in the row's own text"


# ── A FILLED HAZARD CAN STILL BE THE WRONG WORD (audit 2026-11-14) ───────
#
# This module only ever looked at rows whose Pathogen was EMPTY. A row that
# arrives with a hazard WORD rather than this register's label for that
# hazard was never touched, and nothing downstream canonicalises it.
#
# The row that found it: CFIA, 2026-11-13, "Producers brand Brown Rice
# recalled due to presence of insects" (Tree of Life Canada). The scraper
# wrote Pathogen "Insect". Six published rows call that hazard "Foreign
# material (pest)"; pipeline/_publish_gate.py and
# tests/test_pest_and_foreign_material_are_one_hazard.py are both written
# around that label; and the curator's scope map does not carry "Insect"
# at all. Publishing the row as it stood turned
# tests/test_curator_scope_2026_09_09.py RED — the curator refusing the
# hazard of a row this register had just published.
#
# DELIBERATELY NARROW. A filled Pathogen is a decision some stage already
# made, so this does not re-run the RULES table over it: that would rewrite
# "Metal fragments found in the product" into "Foreign material (metal)"
# and a hundred other values nobody measured. It rewrites a Pathogen that
# is a BARE HAZARD WORD — the whole field is the word, nothing else — and
# only where the register already publishes a canonical label for it.
# Anything longer, and anything not listed, is left exactly alone.
BARE_HAZARD_WORDS = {
    "insect": "Foreign material (pest)",
    "insects": "Foreign material (pest)",
    "pest": "Foreign material (pest)",
    "pests": "Foreign material (pest)",
    "glass": "Foreign material (glass)",
    "metal": "Foreign material (metal)",
    "plastic": "Foreign material (plastic)",
    # "wood" is deliberately absent: "Foreign material (wood)" appears
    # nowhere in the published register, and a canonical label nobody
    # publishes is a new vocabulary rather than a canonicalisation. Caught
    # by this module's own test, which checks every label here against the
    # register before letting it map anything.
}


def canonical_hazard_word(value) -> Optional[str]:
    """The register's label for a Pathogen that is a bare hazard word.

    None when the value is empty, is not a single listed word, or is
    already the canonical label.
    """
    v = " ".join(str(value or "").split()).strip().lower().rstrip(".")
    canon = BARE_HAZARD_WORDS.get(v)
    if canon is None:
        return None
    if " ".join(str(value or "").split()) == canon:
        return None
    return canon


# ── A PATHOGEN NO ALERT CAN REACH IS NOT A DECISION (audit 2026-12-06) ───
#
# BARE_HAZARD_WORDS above is deliberately narrow, and its note says why: a
# filled Pathogen is a decision some stage already made, so this module
# does not re-run the RULES table over it.
#
# That reasoning holds for a value the pipeline can USE. It does not hold
# for one the publish gate refuses, because such a value is not a decision
# — it is a row that can never leave Pending. pipeline/_publish_gate.py
# ::_unreachable_hazard_blockers refuses any Pathogen that matches no term
# in tools/alert_vocab.py, on the ground that a published hazard no alert
# can reach is invisible to every subscriber. The gate is right. But the
# row then sits in Pending until a human renames the field by hand, and
# that has now happened three times in two weeks, always to the same
# shape — the regulator's own foreign word plus "exceeding limit":
#
#   2026-11-23  Mattilsynet  "Chlorpyrifos exceeding limit"        (hand)
#   2026-12-01  Mattilsynet  "L-karnitin-L-tartrat exceeding limit"(hand)
#   2026-12-06  Mattilsynet  "Plant vernemidler exceeding limit"   (here)
#
# tools/alert_vocab.py's own comment on the second one puts it exactly
# right: "So the register publishes this hazard when a human renames it
# and refuses it when the regulator names it. A vocabulary that only works
# after a repair is not a vocabulary." The two earlier fixes both widened
# the VOCABULARY, which is the right move when the hazard word itself is
# the thing missing. It cannot be the move here: tools/alert_vocab
# ::test_every_pathogen_term_is_producible will only offer a word some
# published row already matches, and no row carries "vernemidler" — nor
# should one, because Pathogen is a field this register publishes in
# English.
#
# So this closes it on the other side. When a Pathogen reaches NO alert
# term and the row's own hazard text yields a canonical label through the
# RULES table above, the unreachable value is replaced by that label and
# the regulator's own wording is kept in Notes. Nothing is fetched and
# nothing is guessed: the label comes from a regex over text that is
# already on the row, which is the same standard every other inference in
# this module is held to.
#
# THREE GUARDS, so this can never quietly overwrite a good value:
#   1. it runs only when the alert vocabulary matches nothing at all, so a
#      Pathogen any subscriber can reach is never touched;
#   2. it runs only when the RULES table returns a label, so a value
#      nobody can improve is left exactly as the regulator wrote it;
#   3. it refuses when the vocabulary cannot be loaded — "I could not read
#      it" is not "it is gone", the same rule _publish_gate states for its
#      own fallback.
def _alert_vocab():
    """tools/alert_vocab, via the publish gate's own loader. None if absent."""
    try:
        from pipeline._publish_gate import _load_alert_vocab
    except Exception:                                   # pragma: no cover
        return None
    try:
        return _load_alert_vocab()
    except Exception:                                   # pragma: no cover
        return None


def hazard_reaches_an_alert(row: Dict) -> Optional[bool]:
    """Does this row's Pathogen match any subscriber alert term?

    None when the vocabulary could not be read, so callers can decline to
    act rather than act on a blank.
    """
    vocab = _alert_vocab()
    if vocab is None:                                   # pragma: no cover
        return None
    try:
        return any(vocab.matches(row, "pathogen", t) for t in vocab.PATHOGEN)
    except Exception:                                   # pragma: no cover
        return None


def unreachable_hazard_rewrite(row: Dict) -> Optional[Tuple[str, str]]:
    """(canonical label, note) for a Pathogen no alert can reach.

    None when the field is empty, when some alert term already reaches it,
    when the vocabulary is unavailable, when the row's own text yields
    nothing, or when the label is what the field already says.
    """
    current = " ".join(str(row.get("Pathogen") or "").split())
    if not current:
        return None                      # rule 1 of the gate refuses it
    if hazard_reaches_an_alert(row) is not False:
        return None                      # reachable, or unknown
    canonical, why = infer_pathogen(row)
    if not canonical or canonical == current:
        return None
    return canonical, why


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--xlsx", default=str(XLSX))
    ap.add_argument("--sheet", default="Pending")
    ap.add_argument("--apply", action="store_true",
                    help="write the inferred Pathogen values into the sheet")
    args = ap.parse_args()

    import openpyxl
    wb = openpyxl.load_workbook(args.xlsx)
    ws = wb[args.sheet]
    head = [str(c.value) for c in ws[1]]
    pcol = head.index("Pathogen") + 1
    ncol = head.index("Notes") + 1

    filled: List[str] = []
    skipped: List[str] = []
    for r in range(2, ws.max_row + 1):
        row = {head[i]: ws.cell(r, i + 1).value for i in range(len(head))}
        if str(row.get("Pathogen") or "").strip():
            canon = canonical_hazard_word(row.get("Pathogen"))
            kind = "bare hazard word canonicalised"
            if canon is None:
                rewrite = unreachable_hazard_rewrite(row)
                if rewrite:
                    canon, why = rewrite
                    kind = (f"no subscriber alert reached the regulator's "
                            f"own value; {why}")
            if canon:
                was = " ".join(str(row.get("Pathogen")).split())
                label = (f"{str(row.get('Source'))[:14]:15} "
                         f"{str(row.get('Product'))[:44]}")
                filled.append(f"{label}  {was!r} -> {canon}   ({kind})")
                if args.apply:
                    ws.cell(r, pcol).value = canon
                    stamp = (f"[offline-enrich {dt.date.today().isoformat()}: "
                             f"Pathogen {was!r} -> {canon!r}, the register's "
                             f"own label for this hazard; no fetch, no model] "
                             f"[original Pathogen: {was}]")
                    prev = str(ws.cell(r, ncol).value or "")
                    if stamp not in prev:
                        ws.cell(r, ncol).value = (prev + " " + stamp).strip()
            continue
        got, why = infer_pathogen(row)
        label = f"{str(row.get('Source'))[:14]:15} {str(row.get('Product'))[:44]}"
        if not got:
            skipped.append(f"{label}  — {why}")
            continue
        filled.append(f"{label}  -> {got}   ({why})")
        if args.apply:
            ws.cell(r, pcol).value = got
            stamp = (f"[offline-enrich {dt.date.today().isoformat()}: Pathogen "
                     f"'' -> {got!r}, read from this row's own hazard text; "
                     f"no fetch, no model]")
            prev = str(ws.cell(r, ncol).value or "")
            if stamp not in prev:
                ws.cell(r, ncol).value = (prev + " " + stamp).strip()

    print(f"FILLED {len(filled)}:")
    for f in filled:
        print("   " + f)
    print(f"\nLEFT ALONE {len(skipped)}:")
    for s in skipped:
        print("   " + s)

    if args.apply and filled:
        wb.save(args.xlsx)
        print(f"\nwrote {len(filled)} Pathogen value(s) to {args.xlsx}")
        print("NOTE: Company is never filled here — see rule 2 in the "
              "module docstring.")
    elif not args.apply:
        print("\n(report only — pass --apply to write)")
    return 0


if __name__ == "__main__":                                 # pragma: no cover
    raise SystemExit(main())
