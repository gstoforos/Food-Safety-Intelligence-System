"""RappelConso France — official open data API (data.economie.gouv.fr).

KNOWN API LATENCY:
    The open-data endpoint syncs from the consumer-facing site once every
    24 hours. Same-day capture is best-effort; the companion
    review/rappelconso_html_freshness.py hits the live HTML hourly to
    backstop the gap.

ARCHITECTURE (audit 2026-05-06 — major rewrite)
================================================
Production data showed eight of the ten most-recent RappelConso rows
landing in Recalls with Company="Unbranded" and Brand="—" — but the
underlying fiches (e.g. fiche 22184, 22186, 22188) clearly show brand
information mid-page on rappel.conso.gouv.fr. The previous scraper
returned almost no descriptive fields because:

  1. **Field-name probing was too narrow.** RappelConso V2 has at least
     six different fields that can carry brand/manufacturer info, and
     the active code only probed three. When `nom_de_la_marque_du_produit`
     was empty, the row was emitted with Brand="—" even though
     `marques_du_produit` (plural) or `nom_du_fabricant` had data.

  2. **No diagnostics.** When a row came out with empty fields, no log
     line told operators which fields were probed, which were present,
     and which were empty. The pipeline silently degraded to "Unbranded".

  3. **No cross-field fallback.** When the dedicated brand/company
     fields were empty, the scraper didn't fall back to other fields
     that often carry the producer name (e.g. `nom_du_fabricant`,
     `noms_des_modeles_ou_references` often contains "BRAND - product
     name" patterns).

This rewrite:
  • Probes every known field-name variant (V1 + V2 + V3-pre).
  • Tries cross-field synthesis — if no direct brand field but the
    product/model field starts with a brand-shaped token, use that.
  • Logs explicitly per-row which field provided which value.
  • Sets descriptive Notes telling claude-check exactly which fields
    were empty so the reviewer can decide whether to fail or pass.
  • Three-layer fallback (V2 filtered → V2 unfiltered → bulk JSON)
    preserved unchanged.

LANGUAGE NORMALIZATION (audit 2026-05-18)
==========================================
Two gaps were causing French text to leak into English-required fields
in the Recalls sheet:

  1. **Reason field.** Five rows in production had values like
     "présence de salmonelles", "présence de listeria monocytogenes",
     "présence possible de salmonella". These should be English per
     the operator rule (only Product / Company / Brand may stay in
     source language; every other field is English). Class is already
     normalised by ``scrapers/_models._normalize_class_language``; an
     equivalent helper for Reason did not exist. This file now applies
     ``_translate_reason_fr_to_en()`` at emit time. The translator is
     local to RappelConso (not factored to ``_models.py``) because the
     phrase patterns it handles are characteristic of motif_rappel /
     risques_encourus boilerplate — generalising prematurely would
     either over-translate AESAN/BVL/RASFF text or leave RappelConso
     under-covered. When two other scrapers need the same pattern, lift
     it to ``_models.py``.

  2. **"Sans Marque" prefix.** The ``_is_no_brand`` helper used an
     exact-string match on a fixed token list, so values like
     "Sans Marque - Rayon Boucherie Traditionnelle" slipped through
     unrecognised. The recall therefore landed in Recalls with the
     French phrase in both Company and Brand. The helper now also
     accepts prefix matches followed by a separator (-, /, comma, |),
     so "Sans Marque - <anything>" reduces to "Unbranded".
"""
from __future__ import annotations
from datetime import datetime, timedelta
from typing import List, Optional, Dict, Any, Tuple
import logging
import re

from scrapers._base import BaseScraper, fetch
from scrapers._models import Recall
from scrapers._pathogen_vocab import for_languages
from scrapers._company_normalise import normalise_company_brand
from scrapers._product_text import (
    is_identifier_only as _is_identifier_only)

log = logging.getLogger(__name__)


# Tokens that mean "no specific brand named" across French regulator
# vocabulary. Matched case-insensitively. If a brand field contains ONLY
# one of these, we treat it as empty for fallback purposes.
_NO_BRAND_TOKENS = (
    "sans marque", "sans", "no brand", "marque inconnue", "non commercialisé",
    "n/a", "na", "—", "-", "—", "vide", "non communiqué",
    "aucune marque", "aucune", "non concerné",
    # 2026-10-31: the MODEL half of the placeholder pair. Fiche 23951
    # published "sans marque/sans modèle" as a Tier-1 Listeria product
    # name; the pair was already caught by the prefix rule below via
    # "sans marque", but the model half on its own was not in any list,
    # and the fields these tokens guard (Brand, Company and now Product)
    # are populated from whichever RappelConso field is non-empty first.
    "sans modèle", "sans modele", "modèle inconnu", "modele inconnu",
    "aucun modèle", "aucun modele",
)


def _is_no_brand(s: str) -> bool:
    """Return True if ``s`` is a "no brand" marker.

    Accepts three shapes:
      1. Empty / whitespace-only.
      2. Exact token match (case-insensitive) — e.g. "sans marque".
      3. Token PREFIX followed by a separator (audit 2026-05-18) —
         e.g. "Sans Marque - Rayon Boucherie Traditionnelle". Before
         the prefix rule was added, "Sans Marque - Rayon Boucherie
         Traditionnelle" passed _is_no_brand=False and was emitted
         verbatim into Brand and (via the company-fallback) Company.
         Separators recognised: ` - `, `-`, `/`, `|`, `,`, `:`,
         multiple spaces.
    """
    if not s or not s.strip():
        return True
    norm = s.strip().lower()
    if norm in _NO_BRAND_TOKENS:
        return True
    # Prefix-followed-by-separator. We only honour the multi-word
    # tokens here ("sans marque", "no brand", "marque inconnue",
    # "aucune marque", "non commercialisé", "non communiqué",
    # "non concerné"); single-character tokens like "—" or "-" make
    # bad prefixes (every dash-separated brand would match).
    _PREFIX_TOKENS = (
        "sans marque", "no brand", "marque inconnue",
        "aucune marque", "non commercialisé", "non communiqué",
        "non concerné",
        # 2026-10-31, with the pair that found it: see _NO_BRAND_TOKENS.
        "sans modèle", "sans modele", "modèle inconnu", "modele inconnu",
        "aucun modèle", "aucun modele",
    )
    for tok in _PREFIX_TOKENS:
        if norm.startswith(tok):
            rest = norm[len(tok):].lstrip()
            if not rest:
                return True  # exact match safety net
            # Must be followed by a recognised separator, else it's
            # a longer real brand that happens to start with the same
            # letters (defensive — current data has no such case).
            if rest[0] in "-/|,:" or rest.startswith("  "):
                return True
    return False


# ── Audit 2026-05-18: Reason language normalization ────────────────────
# RappelConso's motif_rappel field is free French text. The most common
# shapes seen in production:
#
#   "présence de <pathogen>"
#   "présence possible de <pathogen>"
#   "présence éventuelle de <pathogen>"
#   "présence avérée de <pathogen>"
#   "risque de présence de <pathogen>"
#   "contamination par <pathogen>"
#   "contamination possible par <pathogen>"
#   "soupçon de contamination par <pathogen>"
#   "suspicion de contamination par <pathogen>"
#   "détection de <pathogen>"
#   "découverte de <pathogen>"
#
# These are templated phrases — Mistral wrote about half of them, the
# DGCCRF copy desk wrote the rest, so the grammar is highly stable. A
# regex translator handles them deterministically and cheaply (no LLM
# round-trip). After template translation, a separate pass capitalises
# bare pathogen names that the French data leaves lower-case
# ("salmonelles" → "Salmonella", "listeria monocytogenes" → "Listeria
# monocytogenes").
#
# Patterns are tried in order; first match wins. Each pattern uses
# (?i) for case-insensitive matching and a single capture group for the
# pathogen text, so the replacement can preserve it.
#
# The fragment ``(?:de\s+|d['\u2019]\s*)`` matches both "de salmonelles"
# (space-separated) and "d'escherichia" (apostrophe-elided form before
# a vowel). Both ASCII apostrophe (U+0027) and curly apostrophe
# (U+2019) are accepted because RappelConso emits a mix.
_DE_OR_DELIDED = r"(?:de\s+|d['\u2019]\s*)"
_PAR_OR_PARELIDED = r"(?:par\s+|p['\u2019]\s*)"

# Audit 2026-12-10. RappelConso writes the hazard with a DEFINITE ARTICLE
# as often as without one — "présence de la Salmonella spp.", "présence du
# Listeria" — and the capture group starts after the elision helper above,
# so the article was carried into the English output ("Presence of la
# Salmonella spp."). Optional, and ordered longest-first so "de la" is
# consumed whole rather than leaving "la" behind.
_ART_OPT = (r"(?:de\s+la\s+|de\s+l['\u2019]\s*|de\s+)?"
            r"(?:la\s+|le\s+|les\s+|l['\u2019]\s*|du\s+|des\s+)?")

_REASON_FR_TEMPLATES: Tuple[Tuple[str, str], ...] = (
    # Order matters: more specific patterns ("présence possible de",
    # "présence éventuelle de", "présence avérée de") must come BEFORE
    # the generic "présence de" — first match wins.
    # AUDIT 2026-12-10 — fiche 24265 (Auchan le Poissonnier, moules de
    # bouchot, published 09/12/2026) states its motif as "Suite à la
    # présence de la Salmonella spp. (agent responsable de la
    # salmonellose)". Every pattern in this table is anchored at ^, and
    # none of them knew the "Suite à la ..." lead-in, so the whole motif
    # reached Recalls in French and failed
    # tests/test_reason_is_not_wholly_foreign.py. First in the table
    # because it is the most specific head.
    (r"(?i)^\s*suite\s+[àa]\s+la\s+pr[ée]sence\s+(?!of\s)"
     + _ART_OPT + r"(.+?)\s*\.?\s*$",
        r"Following the presence of \1"),
    (r"(?i)^\s*pr[ée]sence\s+possible\s+" + _DE_OR_DELIDED + r"(.+?)\s*\.?\s*$",
        r"Possible presence of \1"),
    (r"(?i)^\s*pr[ée]sence\s+[ée]ventuelle\s+" + _DE_OR_DELIDED + r"(.+?)\s*\.?\s*$",
        r"Possible presence of \1"),
    (r"(?i)^\s*pr[ée]sence\s+av[ée]r[ée]e?\s+" + _DE_OR_DELIDED + r"(.+?)\s*\.?\s*$",
        r"Confirmed presence of \1"),
    (r"(?i)^\s*risque\s+de\s+pr[ée]sence\s+" + _DE_OR_DELIDED + r"(.+?)\s*\.?\s*$",
        r"Risk of \1 presence"),
    # AUDIT 2026-12-10: `de`/`d'` is OPTIONAL after présence, exactly as it
    # already is after détection/découverte below. RappelConso fiche 24321
    # (E.Leclerc Océane, Tier 1 Listeria) states its motif as the bare
    # "Présence Listeria monocytogenes" — no "de" — so this pattern never
    # matched and the row published in French. Same shape, same fix, three
    # months after the détection half of it was found.
    #
    # The `(?!of\s)` guard is what makes the optional `de` safe: "(?i)
    # pr[ée]sence" also matches the ENGLISH "Presence", so without it an
    # already-translated motif would re-match and emit "Presence of of
    # Listeria monocytogenes". The lookahead makes this pattern idempotent
    # on its own output — the same reasoning written up for détection.
    (r"(?i)^\s*pr[ée]sence\s+(?!of\s)" + _ART_OPT + r"(.+?)\s*\.?\s*$",
        r"Presence of \1"),
    (r"(?i)^\s*contamination\s+possible\s+" + _PAR_OR_PARELIDED + r"(.+?)\s*\.?\s*$",
        r"Possible contamination with \1"),
    (r"(?i)^\s*soup[çc]on\s+de\s+contamination\s+" + _PAR_OR_PARELIDED + r"(.+?)\s*\.?\s*$",
        r"Suspected contamination with \1"),
    (r"(?i)^\s*suspicion\s+de\s+contamination\s+" + _PAR_OR_PARELIDED + r"(.+?)\s*\.?\s*$",
        r"Suspected contamination with \1"),
    (r"(?i)^\s*contamination\s+" + _PAR_OR_PARELIDED + r"(.+?)\s*\.?\s*$",
        r"Contamination with \1"),
    # "Rappel de précaution suite à la détection de X ..." — the DGCCRF
    # wording for a store-cut / secondary recall. Must come BEFORE the
    # bare "détection" patterns, which would otherwise never match
    # because the string does not START with "détection".
    # (audit 2026-09-16 — fiche 23518, produit vendu à la coupe)
    (r"(?i)^\s*rappel\s+de\s+pr[ée]caution\s+suite\s+[àa]\s+la\s+"
     r"d[ée]tection\s+" + _DE_OR_DELIDED + r"(.+?)\s*\.?\s*$",
        r"Precautionary recall following detection of \1"),
    # NOTE (audit 2026-09-16): `de`/`d'` is OPTIONAL after détection /
    # découverte. RappelConso writes the commonest motif WITHOUT it —
    # "Détection salmonelle", "Détection e. coli stec" — so the previous
    # mandatory _DE_OR_DELIDED never matched and those rows reached the
    # published sheet in French, failing tests/test_language_policy.py.
    # The `(?!of\s)` guard matters: "(?i)d[ée]tection" also matches the
    # ENGLISH word "Detection", so with `de` optional an already-English
    # motif ("Detection of Campylobacter spp") would re-match and emit
    # "Detection of of Campylobacter spp". The lookahead makes these
    # patterns idempotent on their own output.
    (r"(?i)^\s*d[ée]tection\s+(?!of\s)(?:" + _DE_OR_DELIDED + r")?(.+?)\s*\.?\s*$",
        r"Detection of \1"),
    (r"(?i)^\s*d[ée]couverte\s+(?!of\s)(?:" + _DE_OR_DELIDED + r")?(.+?)\s*\.?\s*$",
        r"Detection of \1"),
    # Standalone motifs that name no pathogen. Exact boilerplate only —
    # these carry no variable part, so translating them invents nothing.
    # (audit 2026-09-16 — fiches 23519/23524, Brie de Melun AOP)
    (r"(?i)^\s*non\s*-?\s*conformit[ée]\s+microbiologique\s*\.?\s*$",
        "Microbiological non-conformity"),
    (r"(?i)^\s*non\s*-?\s*conformit[ée]\s+chimique\s*\.?\s*$",
        "Chemical non-conformity"),
    (r"(?i)^\s*r[ée]sultats?\s+d['’]\s*autocontr[ôo]les?\s+"
     r"non\s*-?\s*conformes?\s*\.?\s*$",
        "Non-conforming own-check results"),
    # AUDIT 2026-12-10 — PATHOGEN-FIRST MOTIF. Fiche 24324 (Cochonnailles
    # du Haut Bois, choucroute garnie, published 09/12/2026) states
    # "Listeria monocytogenes détectée - < 10 ufc / g": the organism leads
    # and the verb follows it. Every other entry in this table is anchored
    # on a French head word, so none could reach it.
    #
    # LAST IN THE TABLE, deliberately. Its head is `(.+?)` — a wildcard —
    # and first match wins, so any head-anchored wording above must get
    # its turn before this one does.
    #
    # Only the FRENCH participle: "d[ée]tect[ée]e?s?\b" cannot match the
    # English "detected" (after "detecte" the next character is "d", so
    # the \b fails), which keeps the rule idempotent on its own output.
    # Pinned in tests/test_morning_fix_2026_12_10.py.
    (r"(?i)^\s*(.+?)\s+d[ée]tect[ée]es?\b\s*(.*?)\s*\.?\s*$",
        r"\1 detected \2"),
)

# Bare pathogen names that the French data leaves lower-case and/or in
# French-specific spelling. Applied AFTER the template translations so
# they normalise the captured pathogen group as well as any pathogen
# reference that the templates didn't wrap. Order matters — more
# specific must come first (escherichia coli STEC before plain
# escherichia coli; listeria monocytogenes before bare listeria).
_REASON_PATHOGEN_FIXUPS: Tuple[Tuple[str, str], ...] = (
    (r"(?i)\bescherichia\s+coli\s+stec\b",          "E. coli STEC"),
    # RappelConso also writes the abbreviated lower-case form
    # ("Détection e. coli stec" — fiche 23517). Must precede the plain
    # "e. coli" rule so the STEC qualifier is not dropped.
    # (audit 2026-09-16)
    (r"(?i)\be\.?\s*coli\s+stec\b",                 "E. coli STEC"),
    (r"(?i)\bescherichia\s+coli\s+(o\d+)(:h\d+)?\b", r"E. coli \1\2"),
    (r"(?i)\bescherichia\s+coli\b",                  "E. coli"),
    (r"(?i)\blisteria\s+monocytogenes\b",            "Listeria monocytogenes"),
    (r"(?i)\bbacillus\s+cereus\b",                   "Bacillus cereus"),
    (r"(?i)\bclostridium\s+botulinum\b",             "Clostridium botulinum"),
    # Singular "salmonelle" as well as plural (audit 2026-09-16 — the
    # motif "Détection salmonelle" is singular and was left untouched).
    (r"(?i)\bsalmonelles?\b",                        "Salmonella"),
    # `\bspp\.?\b` also matches "spp." INCLUDING its period, so the old
    # form re-fired on its own output and produced "Salmonella spp.."
    # on a second pass. The negative lookahead makes it idempotent.
    # (audit 2026-09-16)
    (r"(?i)\bsalmonella\s+spp\.?(?!\.)\b",           "Salmonella spp."),
    (r"(?i)\bsalmonella\b",                          "Salmonella"),
    (r"(?i)\blisteria\b",                            "Listeria"),
    (r"(?i)\bcamp[yi]lobacter\b",                    "Campylobacter"),
)


# Trailing DGCCRF boilerplate that survives head-only template
# translation. Each entry is fixed wording that names no pathogen, lot or
# firm, so rewriting it invents no meaning. (audit 2026-09-16)
_REASON_FR_TAIL_PHRASES: Tuple[Tuple[str, str], ...] = (
    (r"(?i)\s+sur\s+un\s+produit\s+d[ée]coup[ée]\s+par\s+un\s+magasin\b",
        " on a product cut in store"),
    (r"(?i)\s+sur\s+un\s+produit\s+vendu\s+[àa]\s+la\s+coupe\b",
        " on a product sold loose at the counter"),
    # Longest variant first: the motif often ends "...plan d'autocontrôle
    # microbiologique", and a shorter pattern would strand the adjective.
    (r"(?i)\s+mises?\s+en\s+[ée]vidence\s+dans\s+le\s+cadre\s+"
     r"du\s+plan\s+d['’]\s*autocontr[ôo]les?\s+microbiologiques?\b",
        " found during own-check microbiological testing"),
    (r"(?i)\s+mises?\s+en\s+[ée]vidence\s+dans\s+le\s+cadre\s+"
     r"du\s+plan\s+d['’]\s*autocontr[ôo]les?\b",
        " found during own-check testing"),
    (r"(?i)\s+dans\s+le\s+cadre\s+du\s+plan\s+"
     r"d['’]\s*autocontr[ôo]les?\b",
        " during own-check testing"),
    (r"(?i)\s+lors\s+d['’]\s*un\s+autocontr[ôo]le\b",
        " during an own-check"),
    (r"(?i)\s+par\s+le\s+fabricant\b", " by the manufacturer"),
    (r"(?i)\s+par\s+le\s+fournisseur\b", " by the supplier"),
    # AUDIT 2026-12-10. Two tails that survived head translation on the
    # fiches of 09/12/2026. Both are fixed DGCCRF wording naming no lot,
    # firm or measured value, so rewriting them invents nothing.
    #
    # The disease gloss RappelConso appends to the organism — "(agent
    # responsable de la salmonellose)" on fiche 24265. Written out per
    # disease rather than as a wildcard, so an unknown disease name is
    # left in French and shows up in the next language test rather than
    # being silently half-translated.
    (r"(?i)\(\s*agents?\s+responsables?\s+de\s+la\s+salmonellose\s*\)",
        "(the agent responsible for salmonellosis)"),
    (r"(?i)\(\s*agents?\s+responsables?\s+de\s+la\s+list[ée]riose\s*\)",
        "(the agent responsible for listeriosis)"),
    (r"(?i)\(\s*agents?\s+responsables?\s+de\s+la\s+botulisme\s*\)",
        "(the agent responsible for botulism)"),
    # "ufc" is the French abbreviation for colony-forming units and it
    # reaches Reason inside a measured result ("< 10 ufc / g", fiche
    # 24324). A unit symbol, not a translation judgement.
    (r"(?i)\bufc\s*/\s*(g|ml|l)\b", r"CFU/\1"),
    (r"(?i)\bufc\b", "CFU"),
)


def _translate_reason_fr_to_en(reason: str) -> str:
    """Translate French motif_rappel boilerplate to English.

    Two-pass:
      1. Match a templated phrase ("présence de X", "contamination
         possible par X", …) and rewrite to the English equivalent,
         preserving the pathogen group.
      2. Run pathogen-name fixups so "salmonelles" → "Salmonella" and
         "listeria monocytogenes" → "Listeria monocytogenes".

    If no template matches AND the input contains no French-only token
    we'd be confident about, the input is returned unchanged — the
    function is intentionally narrow. It must never invent meaning.
    Downstream claude-check still gets a verification pass on every
    promoted row and will correct anything this misses.
    """
    if not reason or not reason.strip():
        return reason
    text = reason.strip()
    # Pass 1: template translation. First match wins.
    for pattern, replacement in _REASON_FR_TEMPLATES:
        new = re.sub(pattern, replacement, text)
        if new != text:
            text = new
            break
    # Pass 2: pathogen-name fixups (always applied).
    for pattern, replacement in _REASON_PATHOGEN_FIXUPS:
        text = re.sub(pattern, replacement, text)
    # Pass 3: trailing-clause boilerplate (audit 2026-09-16).
    #
    # Pass 1 translates the HEAD of a motif and keeps the captured tail
    # verbatim, which on the longer DGCCRF wordings left a French tail on
    # an otherwise-English Reason:
    #
    #   "Precautionary recall following detection of E. coli STEC
    #    sur un produit découpé par un magasin"
    #
    # Only exact, pathogen-free boilerplate is listed here, so nothing is
    # invented; an unrecognised tail is still left untouched.
    for pattern, replacement in _REASON_FR_TAIL_PHRASES:
        text = re.sub(pattern, replacement, text)
    text = re.sub(r"\s{2,}", " ", text).strip()
    # Capitalise first letter — pathogen-fixups may have inserted a
    # lowercase pathogen at sentence start (Pass 1's "Presence of \1"
    # placed an unfixed pathogen group right after a capital letter,
    # so the capitalisation should already be fine — but a leading
    # bare-pathogen input like "salmonelles" goes through Pass 2 only
    # and ends up "Salmonella", which is still capitalised correctly).
    # Belt and braces:
    if text and text[0].islower():
        text = text[0].upper() + text[1:]
    return text


# Audit 2026-05-08: capitalized-name heuristic for recovering the recalling
# firm from RappelConso V2 free-text fields (informations_complementaires,
# description_complementaire_risque, distributeurs, motif_rappel) when the
# structured brand/company probes come up empty. RappelConso V2 dropped the
# explicit Company field; the producer's name is now buried in narrative
# text on retail-unbranded recalls (e.g. "Pierre Sajous" for fid 22196).
#
# Strategy:
#   - Look for 2-4 word capitalized phrases that look like company names
#     (e.g. "Pierre Sajous", "Salaisons Jouvin", "Les Ateliers", "Ferme
#     Baracand", "Mont Charvin Salaisons").
#   - Reject phrases that match common French sentence-start words or are
#     all-uppercase short tokens (likely product codes / abbreviations).
#   - Reject geographic / generic / regulatory tokens that appear in
#     French recall narrative ("France", "Europe", "DGCCRF", "Auchan",
#     etc. — unless those ARE the recalling firm, but we can't tell from
#     text alone, and false positives are worse than misses here).
_SENTENCE_STARTERS = {
    # Common French sentence/phrase starters that can be capitalized
    "Le", "La", "Les", "Un", "Une", "Des", "Du", "De", "Au", "Aux",
    "Ce", "Cette", "Ces", "Cet", "Il", "Elle", "Ils", "Elles", "Nous",
    "Vous", "Je", "Tu", "On",
    "Suite", "Apres", "Après", "Avant", "Pour", "Par", "Sans", "Avec",
    "Dans", "Selon", "Lors", "Depuis", "Si", "Bien", "Parmi", "Vers",
    "Sur", "Sous", "Entre", "Chez", "Mais", "Et", "Ou", "Donc", "Or",
    "Ni", "Car",
    # Recall narrative
    "Rappel", "Rappels", "Avis", "Information", "Communication",
    "Produit", "Produits", "Lot", "Lots", "Date", "Dates",
    "Risque", "Risques", "Mesures", "Conduites", "Distribué",
    "Commercialisé", "Vendu", "Acheté", "Acheteur", "Consommateur",
    "Consommer", "Boucherie", "Charcuterie", "Boulangerie",
    "Voir", "Cliquez", "Contactez", "Téléphonez",
    # Regulatory bodies and frameworks (treat as boilerplate, not firm)
    "DGCCRF", "Direction", "Préfecture", "Préfectoral", "Préfet",
    "Ministère", "République", "France", "Europe", "Européen", "Européenne",
    # Hazard phrases (audit 2026-09-05). motif_rappel is one of the texts
    # scanned, and "Présence de Listeria" / "Détection de Salmonella" are
    # capitalised two-word phrases that this scanner accepted as a firm.
    "Présence", "Presence", "Détection", "Detection", "Dépassement",
    "Depassement", "Contamination", "Suspicion", "Teneur", "Absence",
    "Résultat", "Résultats", "Analyse", "Analyses", "Autocontrôle",
    "Possible", "Non", "Listeria", "Salmonella", "Salmonelle",
    "Escherichia", "Bacillus", "Clostridium", "Campylobacter", "Norovirus",
    "Aflatoxine", "Aflatoxines", "Ochratoxine", "Histamine", "Toxine",
    "Toxines", "Mycotoxine", "Mycotoxines", "Corps", "Fragments",
}


def _extract_firm_from_text(*texts: str) -> str:
    """Best-effort recovery of the recalling firm from RappelConso V2
    free-text fields. Scans for 2-4 word capitalized phrases that look
    like company names. Returns "" if nothing plausible is found.

    Conservative by design — false-positives (extracting the wrong name)
    are worse than misses (Claude/Gemini can fill it later from the page).

    Examples that should be recovered:
      "...rappel des produits de la société Pierre Sajous suite à..."
      "...fabriqués par Les Ateliers Charcuterie et distribués par..."
      "...Ferme Baracand recall..."
    """
    import re as _re
    blob = " ".join(t for t in texts if t)
    if not blob or len(blob) < 8:
        return ""
    # Find capitalized name candidates (2-4 words, each starting uppercase)
    # First word cannot be a sentence-starter; must contain at least
    # one lowercase letter (rules out screaming-caps codes like "DLC").
    pattern = _re.compile(
        r"\b([A-ZÀÂÉÈÊËÎÏÔÙÛÜŸÇ][a-zàâéèêëîïôùûüÿç'-]+"
        r"(?:\s+(?:de\s+|du\s+|des\s+|la\s+|le\s+|les\s+|d'|l'|et\s+)?"
        r"[A-ZÀÂÉÈÊËÎÏÔÙÛÜŸÇ][a-zàâéèêëîïôùûüÿç'-]+){0,3})"
    )
    for match in pattern.finditer(blob):
        name = match.group(1).strip()
        words = name.split()
        if len(words) < 2:
            continue  # single capital token = too noisy
        first_word = words[0]
        # Articles like "Les Ateliers" / "Le Comptoir" / "La Boulangerie"
        # are legitimate company-name prefixes — accept them ONLY when
        # followed by a non-starter capitalized word.
        _ARTICLE_PREFIXES = {"Le", "La", "Les", "L'", "Du", "De", "Des"}
        if first_word in _SENTENCE_STARTERS and first_word not in _ARTICLE_PREFIXES:
            continue
        if first_word in _ARTICLE_PREFIXES:
            # Second word must be a "real" capitalized word, not another starter
            if words[1] in _SENTENCE_STARTERS:
                continue
        # Length sanity — too long likely captured a sentence
        if len(name) > 60:
            continue
        # Reject if every word is in starter list
        if all(w in _SENTENCE_STARTERS for w in words):
            continue
        return name
    return ""


def _distributor_as_company(distributeurs: str) -> str:
    """The firm for an unbranded fiche that names no responsible company
    (audit 2026-09-04/05).

    V2 writes `distributeurs` in lower case ("carrefour hyper dax
    uniquement"), so the capitalised-phrase recovery above never sees it,
    and fiches 23420/23421 (rillettes d'oie / steak haché sold "sans
    marque" at one Carrefour, Listeria and Salmonella) left here with
    Company empty — and were evicted by the publish gate on every run.
    The register already writes this case as Company = the distributor
    ("Carrefour Market Gometz-la-Ville", "Super U Mirepoix", "Intermarché
    Hyper Annemasse"). Only a SINGLE named distributor qualifies; a list,
    or a phrase that stands in for a name ("liste ci jointe", "gms",
    "vente directe"), returns "" — never a guess.
    """
    import re as _re
    s = _re.sub(r"\s+", " ", str(distributeurs or "")).strip(" .;,")
    if not s or _re.search(r"[;,/]| - |\bet\b", s):
        return ""
    generic = ("liste", "jointe", "pièce", "piece", "voir ", "cf ", "gms",
               "grandes", "surfaces", "vente directe", "restauration",
               "commerce", "enseigne", "magasins", "national", "france",
               "internet", "en ligne", "distributeurs", "divers", "toute",
               "tous ", "toutes ")
    if any(g in s.lower() for g in generic):
        return ""
    s = _re.sub(r"^uniquement\s+|\s+uniquement$", "", s, flags=_re.I).strip()
    if not s or len(s) > 80:
        return ""
    co, _ = normalise_company_brand(s, "—")
    return co


def _is_non_food_category(cat: str) -> bool:
    """True when the record's top-level category starts with one of the
    portal's non-food categories (accent-insensitive)."""
    import unicodedata as _ud
    c = _ud.normalize("NFKD", str(cat or ""))
    c = "".join(ch for ch in c if not _ud.combining(ch)).lower().strip()
    return any(c.startswith(p) for p in RappelConsoScraper.NON_FOOD_PREFIXES)


def _is_animal_feed_subcategory(subcat: str) -> bool:
    """True when the record's SUB-category says the product is animal feed.

    THE NINE ROWS THAT FOUND IT (morning fix 2026-12-27). Fiches 24471 to
    24479, published 24/12/2026, aflatoxin B1 above the regulatory limit,
    were all emitted by this scraper and all published as human-food
    recalls. Every one is filed by the portal as

        Categorie        "Alimentation"
        Sous-categorie   "Aliments pour animaux d'elevage"

    and says on its own page "Aliment destine a l'alimentation animale" or
    "Mais a destination de l'alimentation animale".

    NON_FOOD_PREFIXES above already holds "animaux", and the comment on it
    says the list is "matched as accent-stripped lower-case PREFIXES of the
    category field only, never on the sub-category". That was written for
    pet food, which RappelConso files under a top-level "Animaux" category.
    LIVESTOCK feed is not filed there: its top-level category is
    "Alimentation", which is food, so the skip never fired and the only
    statement of scope the portal makes about these records — the
    sub-category — was read for a Product fallback and thrown away.

    The vocabulary is _PET_FOOD_RE's, which already recognises "aliments
    pour animaux", "alimentation animale", "diervoeding", "Futtermittel"
    and the rest in six languages. Nothing new to keep in step with the
    portal: the regulator's own classification does the work.

    A SKIP LIST ONLY, like the one above: this is asked about the
    sub-category and nothing else, so no human-food record can be lost to
    it. Held by tests/test_morning_fix_2026_12_27.py.
    """
    if not str(subcat or "").strip():
        return False
    try:
        from pipeline._pathogen_scope import is_pet_food_product
    except Exception:                                        # noqa: BLE001
        return False
    return bool(is_pet_food_product(str(subcat)))


class RappelConsoScraper(BaseScraper):
    AGENCY = "RappelConso (FR)"
    COUNTRY = "France"

    API_BASE = "https://data.economie.gouv.fr/api/explore/v2.1/catalog/datasets"

    # V2 datasets. Both contain identical content.
    DATASETS = (
        "rappelconso-v2-gtin-espaces",
        "rappelconso-v2-gtin-trie",
    )

    # data.gouv.fr ultimate fallback — 40MB JSON refreshed hourly.
    BULK_JSON_URL = ("https://www.data.gouv.fr/api/1/datasets/r/"
                     "7b212733-7f5b-4ff3-b5b2-c7fea20f9cb1")

    PATHOGEN_KEYWORDS = for_languages("en", "fr")

    # ─────────────────────────────────────────────────────────────────
    # FIELD-NAME MAPS — exhaustive. Order matters for _first(): the
    # first non-empty wins. List from most-specific to least-specific.
    # When you add a new candidate, put it where it belongs by
    # specificity (more specific names go first).
    # ─────────────────────────────────────────────────────────────────
    DATE_FIELDS = (
        "date_de_publication",
        "date_publication",
        "date_de_publication_du_rappel",
    )
    CATEGORY_FIELDS = (
        "categorie_de_produit",
        "categorie_produit",
        "categorie",
    )
    SUBCATEGORY_FIELDS = (
        "sous_categorie_de_produit",
        "sous_categorie_produit",
        "sous_categorie",
    )
    # RappelConso's top-level categories other than "Alimentation", as the
    # portal lists them ("Maison-Habitat", "Appareils électriques,
    # électroménager", "Automobiles et moyens de déplacement", "Bébés-
    # Enfants", "Hygiène-Beauté", "Sports-Loisirs", "Vêtements-Mode", ...).
    # Matched as accent-stripped lower-case PREFIXES of the category field
    # only, never on the sub-category, and only as a skip list: a food row
    # cannot be lost to this check. "Animaux" is pet food — out of AFTS
    # scope by the operator rule.
    NON_FOOD_PREFIXES = (
        "maison", "appareils", "automobile", "bebe", "communication",
        "hygiene", "sports", "vetements", "equipements", "animaux",
        "bricolage", "jardin", "produits chimiques", "jouets",
        "puericulture", "sante", "materiel", "mobilier", "electro",
    )
    # BRAND — multiple historical names. Audit 2026-05-07 added the V2
    # canonical name (`marque_produit`) at the top — confirmed from the
    # orchestrator's first-record key dump on the L3 bulk JSON. With this
    # populated, the existing brand-as-Company fallback at scrape() will
    # auto-fill Company too.
    BRAND_FIELDS = (
        "marque_produit",                # ✅ V2 canonical (data.gouv.fr 2026)
        "nom_de_la_marque_du_produit",   # V1 canonical
        "marques_du_produit",            # V2 plural variant
        "nom_des_marques_du_produit",
        "marque_de_produit",
        "marque_du_produit",
        "marque",
    )
    # COMPANY (= recalling firm). V2 appears to have dropped most of the
    # explicit COMPANY fields the V1 schema carried — none of the probes
    # below match the V2 first-record dump (2026-05-07). Brand-as-Company
    # fallback in scrape() now does the heavy lifting; this list remains
    # in case data.gouv.fr re-introduces them or for older V1 records
    # served via a different layer.
    COMPANY_FIELDS = (
        "nom_de_la_societe_responsable_de_la_commercialisation",
        "nom_de_la_societe_responsable_de_la_premiere_mise_sur_le_marche",
        "nom_du_fabricant",
        "conditionneur",
        "societe",
        "responsable_de_la_commercialisation",
        "fabricant",
    )
    # PRODUCT — V2 dropped the plural prefix `noms_des_`. Confirmed
    # 2026-05-07: actual fields are `modeles_ou_references` and
    # `identification_produits`. Also adding `libelle` (the recall title
    # / descriptive label) as a final fallback — a populated title is
    # always better than empty Product, and it lets the brand-from-product
    # synthesizer have something to chew on.
    PRODUCT_FIELDS = (
        "modeles_ou_references",         # ✅ V2 canonical
        "identification_produits",       # ✅ V2 canonical (alt)
        "libelle",                       # ✅ V2 — title fallback
        "noms_des_modeles_ou_references",   # V1
        "noms_des_modeles_ou_des_references",
        "noms_des_modeles_ou_references_du_produit",
        "denomination_du_produit",
        "denomination",
        "produit",
        "modele",
        "reference_produit",
    )
    REASON_FIELDS = (
        "motif_rappel",                  # ✅ V2 canonical (2026-05-07 audit)
        "motif_du_rappel",               # V1
        "motif",
        "raison_du_rappel",
        "description",
    )
    RISKS_FIELDS = (
        # `risques_encourus_par_le_consommateur` is still in the V2 export
        # (kept under its long V1 name even though hidden from the
        # visualisation per the 2023-10-26 changelog). Today's run captures
        # confirm it's the field carrying pathogen text. Keep it first.
        "risques_encourus_par_le_consommateur",
        "description_complementaire_risque",  # ✅ V2 backup (visible in dump)
        "risques_consommateur",          # V2 hypothesised short form
        "risques_encourus",
        "risques",
        "risque",
        "danger",
    )
    CLASS_FIELDS = (
        "nature_juridique_rappel",       # ✅ V2 canonical (2026-05-07 audit)
        "nature_juridique_du_rappel",    # V1
        "nature_du_rappel",
        "nature_juridique",
        "type_de_rappel",
    )
    DISTRIB_FIELDS = (
        "distributeurs",
        "lien_vers_la_liste_des_distributeurs",
        "lieux_de_vente",
    )
    URL_FIELDS = (
        "lien_vers_la_fiche_rappel",
        "lien_vers_la_fiche",
        "lien",
    )
    FID_FIELDS = (
        "identifiant_unique_de_l_alerte",
        "identifiant_unique_de_la_fiche",
        "id",
    )
    REF_FIELDS = (
        "reference_fiche",
        "numero_de_la_fiche",
        "reference_de_la_fiche",
        "numero",
    )

    # ─────────────────────────────────────────────────────────────────
    # Helper utilities
    # ─────────────────────────────────────────────────────────────────
    def _first(self, rec: Dict[str, Any], candidates: tuple,
               which: str = "") -> Tuple[str, str]:
        """Return (value, field_name) — the first candidate that yielded
        a non-empty value. Returns ('', '') if everything was empty.
        ``which`` is a label used for diagnostics only.
        """
        for c in candidates:
            v = rec.get(c)
            if v not in (None, "", "—", "-"):
                return str(v).strip(), c
        return "", ""

    def _first_named_product(self, rec: Dict[str, Any],
                             candidates: tuple) -> Tuple[str, str]:
        """Return (value, field) — the first candidate that NAMES a food.

        Like ``_first``, but keeps walking past a candidate that holds only
        packaging words, units and codes. ``_first`` stops at the first
        non-empty value, which on a fiche with two code-shaped fields in a
        row never reaches ``libelle`` (the heading). Returns ('', '') when
        every candidate is empty or an identifier list.

        A "NO BRAND / NO MODEL" PAIR IS NOT A PRODUCT NAME EITHER
        (2026-10-31, the third instance of this class). Fiche 23951,
        published 29/10/2026, promoted to Recalls and published Tier 1:

            Product   "sans marque/sans modèle"
            libelle   "Salade de riz composée"   (the real denomination)
            risque    Listeria monocytogenes

        The register told a dashboard reader that a Listeria recall was
        about a thing with no brand and no model. The walk never reached
        ``libelle`` because the value it picked is neither empty nor an
        identifier list — ``_is_identifier_only`` counts letters, and
        "sans marque/sans modèle" is all letters. It is, however, exactly
        what ``_is_no_brand`` was written to recognise, prefix-plus-
        separator rule included, so the test costs nothing new: the same
        helper that already keeps this text out of Brand now keeps it out
        of Product.
        """
        for c in candidates:
            v = rec.get(c)
            if v in (None, "", "—", "-"):
                continue
            s = str(v).strip()
            if not s or _is_identifier_only(s) or _is_no_brand(s):
                continue
            return s, c
        return "", ""

    def _diagnostic(self, rec: Dict[str, Any], candidates: tuple) -> str:
        """Return a compact 'field=value | field=' summary for logs."""
        parts = []
        for c in candidates:
            v = rec.get(c)
            if v in (None, ""):
                parts.append(f"{c}=")
            else:
                parts.append(f"{c}={str(v)[:30]!r}")
        return " | ".join(parts)

    # ─────────────────────────────────────────────────────────────────
    # Layer 1 — V2 API with server-side filter
    # ─────────────────────────────────────────────────────────────────
    def _try_dataset_filtered(self, dataset: str, since_days: int):
        """L1: server-side date filter. The V2 datasets
        (rappelconso-v2-gtin-espaces, rappelconso-v2-gtin-trie) are
        food-only by definition — no need to filter by category.

        Audit 2026-05-06: previously also AND'd categorie_de_produit =
        "Alimentation" — that was the V1 value, V2 categories are
        "Viandes" / "Plats préparés et snacks" / etc. The legacy filter
        returned 0 rows in production for every V2 query, forcing
        fallthrough to L2 (unfiltered) every run.
        """
        url = f"{self.API_BASE}/{dataset}/records"
        cutoff = (datetime.utcnow() - timedelta(days=since_days)).strftime("%Y-%m-%d")
        for date_field in self.DATE_FIELDS:
            # Backfill 2026-12-21: the explore v2.1 API caps `limit` at 100
            # (a larger value is refused), so a long window is paged with
            # `offset` until a short page comes back. A 7-day window is one
            # page, as before; since_days=356 reaches January 1.
            results = []
            for offset in range(0, 10000, 100):
                params = {
                    "where": f'{date_field} >= "{cutoff}"',
                    "limit": 100,
                    "offset": offset,
                    "order_by": f"{date_field} DESC",
                }
                r = fetch(self.session, url, params=params)
                if not r or r.status_code != 200:
                    break
                try:
                    page = r.json().get("results", [])
                except Exception:
                    break
                results.extend(page)
                if len(page) < 100:
                    break
            if results:
                log.info("RappelConso L1 dataset=%s field=%s -> %d records",
                         dataset, date_field, len(results))
                return results
        return None

    # ─────────────────────────────────────────────────────────────────
    # Layer 2 — V2 API unfiltered, client-side filter
    # ─────────────────────────────────────────────────────────────────
    def _try_dataset_unfiltered(self, dataset: str):
        url = f"{self.API_BASE}/{dataset}/records"
        for date_field in self.DATE_FIELDS:
            params = {
                "limit": 500,
                "order_by": f"{date_field} DESC",
            }
            r = fetch(self.session, url, params=params)
            if not r or r.status_code != 200:
                continue
            try:
                data = r.json()
            except Exception:
                continue
            results = data.get("results", [])
            if results:
                log.info("RappelConso L2 dataset=%s order_by=%s -> %d records",
                         dataset, date_field, len(results))
                return results
        return None

    # ─────────────────────────────────────────────────────────────────
    # Layer 3 — data.gouv.fr bulk JSON
    # ─────────────────────────────────────────────────────────────────
    def _try_bulk_json(self):
        try:
            r = fetch(self.session, self.BULK_JSON_URL)
            if not r or r.status_code != 200:
                return None
            data = r.json()
            if isinstance(data, list):
                results = data
            elif isinstance(data, dict) and "data" in data:
                results = data["data"]
            else:
                return None
            log.info("RappelConso L3 bulk JSON -> %d total records", len(results))
            return results
        except Exception as e:
            log.warning("RappelConso L3 bulk JSON failed: %s", e)
            return None

    # ─────────────────────────────────────────────────────────────────
    # Cross-field synthesis — when dedicated brand/company fields are
    # empty, try to extract from the product description, motif, etc.
    # ─────────────────────────────────────────────────────────────────
    def _synthesize_brand_from_product(self, product: str) -> str:
        """RappelConso operators sometimes write product strings like
        'BRAND - Description' or 'BRAND model - 500 g'. If the dedicated
        brand fields were empty but the product field starts with a
        brand-shaped token (1-3 words, leading capital, before a separator),
        return that token.

        Pattern: text up to the first " - ", " – ", " — ", or " : "
        separator. Constraints: first character must be a letter (no
        leading numbers); total length 2-40; not a generic category word.
        """
        if not product:
            return ""
        # Allow any case after the first letter — operators write "BRAND model"
        # and "Saint-Albray" alike. Match anything up to the first separator.
        m = re.match(
            r"^([A-ZÀ-ÝŒ][\w\-'’À-ÝÀ-ÿœ\s]{1,38}?)\s*[-–—:]\s+",
            product,
        )
        if not m:
            return ""
        candidate = m.group(1).strip()
        # Reject if the candidate is just a category word
        category_words = {
            "viandes", "plats", "produits", "boissons", "fruits", "légumes",
            "produits laitiers", "snacks", "aliments",
        }
        if candidate.lower() in category_words:
            return ""
        if 2 <= len(candidate) <= 40:
            return candidate
        return ""

    # ─────────────────────────────────────────────────────────────────
    # Main scrape
    # ─────────────────────────────────────────────────────────────────
    def scrape(self, since_days: int = 30) -> List[Recall]:
        cutoff_dt = datetime.utcnow() - timedelta(days=since_days)
        cutoff = cutoff_dt.strftime("%Y-%m-%d")

        results = None
        used_layer = None

        for ds in self.DATASETS:
            results = self._try_dataset_filtered(ds, since_days)
            if results is not None:
                used_layer = f"L1/{ds}"
                break

        if results is None:
            for ds in self.DATASETS:
                results = self._try_dataset_unfiltered(ds)
                if results is not None:
                    used_layer = f"L2/{ds}"
                    break

        if results is None:
            results = self._try_bulk_json()
            if results is not None:
                used_layer = "L3/bulk-json"

        if not results:
            log.warning("RappelConso: ALL three layers failed or empty. "
                        "Manual investigation required.")
            return []

        log.info("RappelConso: using layer %s with %d candidate records",
                 used_layer, len(results))

        # On the FIRST record, dump the full key list so operators can
        # see which V2 column names actually came back. Helpful when
        # the upstream rename a field — we'll see it in next workflow log.
        if results:
            sample_keys = sorted(results[0].keys())
            log.info("RappelConso: first record has %d fields: %s",
                     len(sample_keys), ", ".join(sample_keys[:30])
                     + ("..." if len(sample_keys) > 30 else ""))

        out: List[Recall] = []
        skipped_by_date = 0
        skipped_by_pathogen = 0
        skipped_non_food = 0
        rows_with_empty_company = 0
        rows_with_synthesized_brand = 0

        for rec in results:
            try:
                pub_date, _ = self._first(rec, self.DATE_FIELDS)
                pub_date = pub_date[:10]
                if pub_date and pub_date < cutoff:
                    skipped_by_date += 1
                    continue

                # Audit 2026-05-06: removed the legacy V1 filter
                #   if cat and "alimentation" not in cat.lower(): continue
                # which dropped every V2 row. V2 categories are "Viandes",
                # "Plats préparés et snacks", "Aliments diététiques et
                # nutrition", etc. — never "Alimentation". The V2 datasets
                # are food-only by definition, so no filter needed here.
                cat, _ = self._first(rec, self.CATEGORY_FIELDS)
                # cat is collected for downstream use (Notes enrichment,
                # fallback Product) — and, since 2026-09-05, for ONE
                # negative check. "Food-only by definition" above was not
                # true: fiche 23001 (FertilTech copper sulphate, filed under
                # "Maison-Habitat > Produits chimiques", nickel sulphate
                # hazard) came through this scraper on 2026-09-03 AND again
                # on 2026-09-04 after being archived out of scope. A record
                # whose top-level category is one of RappelConso's non-food
                # categories is skipped; anything else (Alimentation, or a
                # V2 food sub-category surfacing in this field) still passes,
                # so no food row can be lost to this check.
                # The portal's own SUB-category is the only place a
                # livestock-feed record says so; see
                # _is_animal_feed_subcategory for the nine rows this cost.
                _subcat_scope, _ = self._first(rec, self.SUBCATEGORY_FIELDS)
                if _subcat_scope and _is_animal_feed_subcategory(_subcat_scope):
                    skipped_non_food += 1
                    log.info(
                        "RappelConso fid=%s skipped: sub-category %r is "
                        "animal feed, and AFTS-FSIS is a human-food register",
                        self._first(rec, self.FID_FIELDS)[0],
                        str(_subcat_scope)[:80])
                    continue
                if cat and _is_non_food_category(cat):
                    skipped_non_food += 1
                    log.info("RappelConso: skipped non-food fiche %s (%s)",
                             self._first(rec, self.FID_FIELDS)[0], cat)
                    continue

                reason, reason_field = self._first(rec, self.REASON_FIELDS)
                risks, risks_field = self._first(rec, self.RISKS_FIELDS)
                reason_text = (reason + " " + risks).lower()
                if not any(p in reason_text for p in self.PATHOGEN_KEYWORDS):
                    skipped_by_pathogen += 1
                    continue

                fid, _ = self._first(rec, self.FID_FIELDS)
                if not fid:
                    fid, _ = self._first(rec, self.REF_FIELDS)

                url, _ = self._first(rec, self.URL_FIELDS)
                if not url and fid:
                    url = f"https://rappel.conso.gouv.fr/fiche-rappel/{fid}/Interne"

                # ─── Brand / Company / Product extraction ───────────
                brand_raw, brand_field = self._first(rec, self.BRAND_FIELDS)
                company_raw, company_field = self._first(rec, self.COMPANY_FIELDS)
                product_raw, product_field = self._first(rec, self.PRODUCT_FIELDS)

                # If brand field had only "Sans marque", treat as empty
                # so we can fall back to other sources. Track the flag —
                # if we can't recover Company from secondary fields below,
                # we'll set Brand="Unbranded" (per audit 2026-05-08 rule)
                # rather than emit a meaningless "—".
                was_unbranded = False
                if _is_no_brand(brand_raw):
                    was_unbranded = True
                    brand_raw = ""
                    brand_field = ""

                # Cross-field synthesis: if no brand but product looks
                # like "BRAND - description", lift the brand from there
                synthesized = ""
                if not brand_raw and product_raw:
                    synthesized = self._synthesize_brand_from_product(product_raw)
                    if synthesized:
                        brand_raw = synthesized
                        brand_field = "(synthesized from product)"
                        rows_with_synthesized_brand += 1

                # ── Audit 2026-05-08: V2 Company recovery from free text ──
                # When standard probes fail (RappelConso V2 dropped explicit
                # Company field on retail-unbranded recalls), try to extract
                # the recalling firm from informations_complementaires,
                # description_complementaire_risque, distributeurs, and
                # motif_rappel. The same row class previously produced empty
                # Company → Pending row → Claude FAIL ("page DOES name
                # company") → stuck loop. Now we try harder before giving up.
                recovered_firm = ""
                if not company_raw:
                    info_text = str(rec.get("informations_complementaires") or "")
                    risk_text = str(rec.get("description_complementaire_risque") or "")
                    motif_text = str(rec.get("motif_rappel") or rec.get("motif_du_rappel") or "")
                    distrib_text = str(rec.get("distributeurs") or "")
                    pub_text = str(rec.get("informations_complementaires_publiques") or "")
                    recovered_firm = _extract_firm_from_text(
                        info_text, risk_text, motif_text, distrib_text, pub_text,
                    )
                    if recovered_firm:
                        company_raw = recovered_firm
                        company_field = "(recovered from free text)"
                    elif was_unbranded or not brand_raw:
                        distributor = _distributor_as_company(distrib_text)
                        if distributor:
                            company_raw = distributor
                            company_field = "(distributor, unbranded fiche)"

                # If we still have no Company, fall back to Brand
                # (single retailer's own-brand recalls). If we have no
                # Brand either AND the row was originally "sans marque",
                # set Brand="Unbranded" (per the reviewer-prompts v2 rule
                # — these are loose retail products with no brand).
                if not company_raw:
                    company_raw = brand_raw
                if was_unbranded and not brand_raw:
                    brand_raw = "Unbranded"

                # Per-row diagnostic when Company ends up empty —
                # operators can grep for this pattern to see exactly
                # which fields were probed.
                if not company_raw:
                    rows_with_empty_company += 1
                    log.warning(
                        "RappelConso fid=%s URL=%s — empty Company after "
                        "all probes. Brand probes: %s | Company probes: %s | "
                        "Product probes: %s",
                        fid, url[:60],
                        self._diagnostic(rec, self.BRAND_FIELDS)[:200],
                        self._diagnostic(rec, self.COMPANY_FIELDS)[:200],
                        self._diagnostic(rec, self.PRODUCT_FIELDS)[:120],
                    )

                co, br = normalise_company_brand(company_raw, brand_raw or "—")

                # Subcategory as Product-fallback ONLY when product field is
                # genuinely empty. The subcategory is often a useless
                # category label like "viandes" — shouldn't masquerade
                # as the product description. When we do fall back,
                # stamp Notes so claude-check knows to enrich.
                product_for_emit = product_raw
                product_is_subcat_fallback = False
                product_was_identifier = False
                # ── A LOT-CODE LIST IS NOT A PRODUCT NAME (2026-10-22) ────
                #
                # The fallback below fires only when the product field is
                # EMPTY. `modeles_ou_references` is tried first and often
                # holds the packaging/lot line instead of a name, and a
                # non-empty code list satisfied the `if not` test, so the
                # real name in `libelle` was never reached.
                #
                # THE ROW THAT FOUND THIS. Fiche 23905, published
                # 2026-10-21, promoted to Recalls on 2026-10-22:
                #   modeles_ou_references
                #     "Sachet 1Kg: C120261010A106 - Sachet 1Kg:
                #      C120261010A107 - Sachet 2Kg: C120261010B306 -
                #      Sachet 2Kg: C120261010B307"
                #   libelle (the page heading, read on the fiche itself)
                #     "SUCRE ROUX PURE CANNE"
                # The register published the four lot codes as the product.
                # A reader of the dashboard cannot tell what was recalled,
                # the alert vocabulary has nothing to match, and
                # _publish_gate's own
                # _product_is_an_identifier_blockers_2026_10_20 exists
                # precisely to refuse this shape — it did not fire because
                # the unit words ("Sachet") supply the letters it counts.
                #
                # Fix the SOURCE rather than the gate: walk on to the next
                # PRODUCT_FIELDS candidate whenever the one we picked is a
                # bare identifier. `libelle` is in that tuple already, so
                # no new field and no new request. Stamped, because a
                # heading is a weaker source than a denomination.
                # IT STOPPED AT THE FIRST REPLACEMENT (2026-10-24).
                #
                # `self._first` returns the first NON-EMPTY candidate, and
                # the code below accepted it only if it was not itself an
                # identifier — but then gave up. PRODUCT_FIELDS is ordered
                # `modeles_ou_references, identification_produits, libelle`,
                # and `identification_produits` is where the GTIN/DLC block
                # lives, so on a fiche whose references field is also a code
                # list the walk landed on the GTIN block and stopped one
                # field short of `libelle`, the heading.
                #
                # BOTH ROWS THAT FOUND IT were published Tier 1 on
                # 2026-10-23 carrying the GTIN block as their Product, with
                # this function's own "taken from the fiche title" stamp in
                # Notes saying the heading had been used when it had not:
                #   fiche 23922  references '..'  -> GTIN block published
                #                heading "Blanquette St Jacques"
                #   fiche 23914  references 'Barquette de 200g, …'
                #                -> GTIN block published
                #                heading "Noix de Saint Jacques de la Baie
                #                de Saint Brieuc Label Rouge"
                # (The GTIN block also escaped _is_identifier_only itself,
                # because "date limite de consommation" supplied the letters
                # it counts — fixed in scrapers/_product_text.)
                #
                # Walk ON instead of stopping: take the first candidate that
                # is neither empty nor an identifier. If every candidate is
                # one, leave the value EMPTY so the subcategory fallback
                # fires and the publish gate sees a row it can refuse —
                # publishing a code list is the one outcome never wanted.
                #
                # 2026-10-31: the same walk now also fires on a "sans
                # marque/sans modèle" placeholder pair — see
                # _first_named_product for fiche 23951, which published
                # that string as a Tier-1 Listeria product name.
                if product_for_emit and (_is_identifier_only(product_for_emit)
                                         or _is_no_brand(product_for_emit)):
                    better, better_field = self._first_named_product(
                        rec,
                        tuple(f for f in self.PRODUCT_FIELDS
                              if f != product_field),
                    )
                    if better:
                        log.info(
                            "RappelConso fid=%s — product field %r held only "
                            "identifiers (%r); using %r instead",
                            fid, product_field, product_for_emit[:60],
                            better_field)
                        product_for_emit = better
                        product_was_identifier = True
                    else:
                        log.warning(
                            "RappelConso fid=%s — EVERY product field is "
                            "identifiers only (%s); emitting an empty "
                            "Product so the gate refuses the row rather "
                            "than publishing a code list",
                            fid,
                            self._diagnostic(rec, self.PRODUCT_FIELDS)[:200])
                        product_for_emit = ""
                if not product_for_emit:
                    subcat, _ = self._first(rec, self.SUBCATEGORY_FIELDS)
                    product_for_emit = subcat
                    product_is_subcat_fallback = True

                distrib, _ = self._first(rec, self.DISTRIB_FIELDS)
                klass, _ = self._first(rec, self.CLASS_FIELDS)

                # Audit 2026-05-18: translate French motif_rappel
                # boilerplate to English before emit. Class is already
                # handled downstream in scrapers/_models.py
                # (_normalize_class_language), so no scraper-side work
                # for Class. See _translate_reason_fr_to_en() docstring.
                reason_en = _translate_reason_fr_to_en(reason)

                # Notes — encode field provenance for claude-check
                notes_parts = [distrib[:120]] if distrib else []
                # The regulator's own classification, recorded so a
                # downstream gate can read it rather than guess from a
                # product name. pipeline/_publish_gate._animal_feed_blockers
                # reads exactly this stamp.
                if _subcat_scope:
                    notes_parts.append(
                        "[sous-categorie: %s]" % str(_subcat_scope)[:90])
                if not company_raw and not brand_raw:
                    notes_parts.append(
                        "[scraper-flag: no Company/Brand from API — "
                        "claude-check please extract from page]"
                    )
                if product_is_subcat_fallback:
                    notes_parts.append(
                        "[scraper-flag: Product is subcategory fallback]"
                    )
                if product_was_identifier:
                    notes_parts.append(
                        "[scraper-flag: Product taken from the fiche title; "
                        "the model/reference field held only lot codes]"
                    )
                if synthesized:
                    notes_parts.append(
                        f"[scraper: brand synthesized from product field]"
                    )

                out.append(self._new_recall(
                    Date=pub_date,
                    Company=co,
                    Brand=br,
                    Product=product_for_emit[:300],
                    Pathogen=risks[:200],
                    Reason=reason_en[:300],
                    Class=klass or "Voluntary",
                    URL=url,
                    Outbreak=0,
                    Notes=" ".join(notes_parts)[:300],
                ))
            except Exception as e:
                log.warning("RappelConso row parse failed: %s", e)

        log.info(
            "RappelConso: %d pathogen recalls (skipped: %d by date, "
            "%d non-pathogen, %d non-food category). Quality flags: "
            "%d empty Company, %d brand synthesized.",
            len(out), skipped_by_date,
            skipped_by_pathogen, skipped_non_food, rows_with_empty_company,
            rows_with_synthesized_brand,
        )
        return out
