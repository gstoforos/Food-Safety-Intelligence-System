# -*- coding: utf-8 -*-
"""Morning fix pass 2026-11-29 — the three defects found, pinned.

Each class below holds ONE bug shape, not one row. The rows that found them
are named in the docstrings so a later reader can re-measure.

  1. THE MISSING METAL. FOREIGN_MATTER carried a bare noun for glass in
     eleven languages and for plastic in thirteen, and for metal in two
     (Italian, Greek). "morceaux de verre" matched; "morceaux de métal" —
     the ordinary French phrasing, used by both RappelConso and MAPAQ —
     matched nothing at all, and neither did a bare English "metal".

  2. THE ALLERGEN LEXICON HAD THE WIDER HAYSTACK. Every in-scope accept in
     classify() reads pathogen+reason (the hazard text). The allergen
     REJECT read pathogen+reason+product. So the one branch that throws a
     recall away could see a field that no branch which keeps it could —
     and a news-discovered row puts the regulator's headline in Product.

  3. THE ALERT-REACHABILITY VERDICT was not a repairable defect, so a row
     the publish gate held on its Pathogen could never be re-promoted
     after that Pathogen was repaired.

Shapes 1 and 2 compounded on one row: MAPAQ QC 2026-11-27, Les
Poissonneries Odessa inc., "Présence possible de morceaux de métal dans
les coquilles du pêcheur". It classified reject/allergen on the word
"poisson", went to Weekly_Rejected, and the morning pass of 2026-11-28
added the recall BY HAND — leaving the register holding the recall AND an
archive row calling it an out-of-scope allergen.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:                               # pragma: no cover
    sys.path.insert(0, str(ROOT))

from pipeline.gap_finder.rules import (                     # noqa: E402
    _FM_BARE_MATERIALS,
    _FM_BOUND,
    _FM_CONTEXT_N,
    _FOREIGN_MATTER_N,
    _contains_any,
    _normalize,
    _normalize_keep_accents,
    classify,
)


def _fm_match(text: str):
    """The foreign-matter lexicon exactly as classify() consults it."""
    n = _normalize(text)
    acc = _normalize_keep_accents(text)
    hit = _contains_any(n, _FOREIGN_MATTER_N, bound_extra=_FM_BOUND,
                        _haystack_accented=acc)
    if hit and hit in _FM_BARE_MATERIALS and not any(t in n for t in _FM_CONTEXT_N):
        # Order-independent fallback, as classify() does it (2026-11-29).
        hit = _contains_any(n, _FOREIGN_MATTER_N - _FM_BARE_MATERIALS,
                            bound_extra=_FM_BOUND, _haystack_accented=acc)
    return hit


# ── 1. THE MISSING METAL ──────────────────────────────────────────────────

class TestABareMetalNounIsForeignMatter:
    """The row that found it: MAPAQ QC, coquille du pêcheur, 2026-11-27."""

    #: The regulator's own phrasing in each language the fleet covers.
    #: Every one names a metal object IN a food, so every one must match.
    HAZARDS = [
        "Présence possible de morceaux de métal",                    # fr MAPAQ
        "présence de fragments métalliques dans le produit",         # fr
        "possible presence of pieces of metal",                      # en
        "metal fragments found in the product",                      # en
        "Metallteile im Produkt gefunden",                           # de
        "Fremdkörper aus Metall",                                    # de
        "posible presencia de trozos de metal",                      # es
        "presença de fragmentos de metal",                           # pt
        "aanwezigheid van deeltjes metaal",                          # nl
        "fremmedlegeme av metall",                                   # no/da
        "metallinpaloja tuotteessa",                                 # fi
        "kawałki metalu w produkcie",                                # pl
        "possibile presenza di frammenti di metallo",                # it
    ]

    @pytest.mark.parametrize("hazard", HAZARDS)
    def test_the_lexicon_matches_it(self, hazard):
        assert _fm_match(hazard), (
            f"{hazard!r} names a metal object in a food and the "
            f"foreign-matter lexicon cannot see it. Glass and plastic each "
            f"have a bare noun in a dozen languages; metal must too — "
            f"otherwise 'morceaux de verre' is a recall and 'morceaux de "
            f"métal' is nothing (morning fix 2026-11-29)."
        )

    @pytest.mark.parametrize("hazard", HAZARDS)
    def test_it_is_in_scope_at_the_classifier(self, hazard):
        c = classify(pathogen="", reason=hazard, product="")
        assert c.verdict == "accept", (
            f"{hazard!r} classified {c.verdict}/{c.category}. Foreign "
            f"material is in the printed AFTS scope (Rule B reject retired "
            f"2026-09-30)."
        )

    #: PACKAGING, not a hazard. Each carries a bare material noun and NO
    #: word saying anything is in the food, so the context guard must veto
    #: it. This is the 2026-06-26 FSIS chicken-Caesar-wrap audit, which the
    #: metal additions must not reopen.
    PACKAGING = [
        "conditionné dans une boîte en métal",
        "packaged in a metal can",
        "produits conditionnés dans un pot en verre",
        "in einer Metalldose abgefüllt",
        "clear plastic wrapped packages",
        "sold in a glass jar",
    ]

    @pytest.mark.parametrize("text", PACKAGING)
    def test_packaging_wording_is_not_a_foreign_body_recall(self, text):
        assert _fm_match(text) is None, (
            f"{text!r} describes PACKAGING. A bare material noun must be "
            f"accepted only when the hazard text also says something is IN "
            f"the food (audit 2026-06-26)."
        )
        c = classify(pathogen="", reason=text, product="")
        assert c.category != "foreign_matter", (
            f"{text!r} classified as foreign matter on packaging wording."
        )

    def test_metal_is_word_bounded(self):
        """'metal' must not match inside an unrelated longer word."""
        for text in ("metallurgical analysis of the plant",
                     "Blackstone Foods pieces", "plastisk deformasjon"):
            assert _fm_match(text) is None, (
                f"{text!r} matched the foreign-matter lexicon. The bare "
                f"metal nouns are in _FM_BOUND for exactly this reason."
            )


# ── 2. THE ALLERGEN LEXICON HAD THE WIDER HAYSTACK ────────────────────────

class TestAnAllergenWordNeverOutranksAnInScopeHazard:
    """The row that found it: MAPAQ QC, coquille du pêcheur, 2026-11-27.

    Pathogen 'poisson', Product the metal headline, Reason empty. The
    allergen lexicon reached the Product; every accept branch could not.
    """

    #: (pathogen, reason, product) with the hazard ONLY in the product, and
    #: an allergen ingredient word somewhere in the row — the exact shape a
    #: news-discovered gap-finder row has.
    VETOED = [
        ("poisson", "", "Mise en garde à la population - Présence possible "
                        "de morceaux de métal dans les coquilles du pêcheur "
                        "préparées et vendues par l'entreprise Les "
                        "Poissonneries Odessa inc."),
        ("", "", "Rappel de lait infantile pour présence de corps étranger"),
        ("fish", "", "Recall of fish fingers because they may contain "
                     "pieces of metal"),
        ("", "", "Recall of wheat crackers for aflatoxin above the limit"),
        # NOTE 2026-11-29: the wording here is "excessive lead", not "lead
        # above the legal limit". A BARE "lead" is in the heavy-metal
        # lexicon and "lead above the legal limit" still matches nothing,
        # which looks like a second vocabulary gap — but no row in the
        # register carries that wording, so it is reported to the operator
        # unmeasured rather than fixed blind. Widening a heavy-metal
        # lexicon on a guess risks false accepts in the other direction.
        ("milk", "", "Chocolate recalled for excessive lead content"),
    ]

    @pytest.mark.parametrize("pathogen,reason,product", VETOED)
    def test_the_in_scope_hazard_wins(self, pathogen, reason, product):
        c = classify(pathogen=pathogen, reason=reason, product=product)
        assert c.verdict == "accept", (
            f"classified {c.verdict}/{c.category} on {c.matched_term!r}. "
            f"The row's own text names an in-scope hazard; an allergen "
            f"INGREDIENT word must not throw the recall away. A false "
            f"allergen match rejects a real recall, while an allergen-only "
            f"row merely reaches the publish gate, which refuses it there."
        )
        assert c.category != "allergen"

    #: Allergen-ONLY recalls. Rule B still rejects every one of these, so
    #: the veto cannot be a hole in the scope.
    STILL_REJECTED = [
        ("moutarde", "", "Présence non déclarée de moutarde dans des "
                         "empanadas aux trois fromage"),
        ("", "", "Rückruf: Allergen Senf auf Hakubaku Soba (Bio) Nudeln "
                 "nicht deklariert"),
        ("", "", "Abdallah Candies Plain Chocolate Fudge undeclared walnut "
                 "allergen"),
        ("", "", "Minton & Donello Original Muesli recalled because of "
                 "undeclared Brazil nuts"),
        ("", "", "Advertencia para personas con alergia a la mostaza: "
                 "presencia de mostaza en noodles"),
        # Packaging wording plus an allergen word: the bare-material guard
        # must hold inside the veto too, or "pot en verre" would rescue
        # every allergen row that mentions a jar.
        ("", "", "tous les produits conditionnés dans un pot en verre lait"),
    ]

    @pytest.mark.parametrize("pathogen,reason,product", STILL_REJECTED)
    def test_an_allergen_only_recall_is_still_out_of_scope(
            self, pathogen, reason, product):
        c = classify(pathogen=pathogen, reason=reason, product=product)
        assert (c.verdict, c.category) == ("reject", "allergen"), (
            f"classified {c.verdict}/{c.category} on {c.matched_term!r}. "
            f"Allergen-only is out of scope under Rule B and the "
            f"2026-11-29 veto must not have widened the scope."
        )

    def test_a_named_pathogen_still_decides_the_category(self):
        """The veto runs last; it must not outrank a pathogen accept."""
        c = classify(pathogen="", reason="Listeria monocytogenes detected",
                     product="clear plastic wrapped packages")
        assert c.category == "pathogen", (
            f"got {c.category}/{c.matched_term!r} — glass or plastic in a "
            f"Listeria product is a Listeria recall."
        )


# ── 3. AN UNAPPROVED SUBSTANCE IS IN SCOPE IN EVERY LANGUAGE ──────────────

class TestAnUnapprovedSubstanceIsInScope:
    """The row that found it: Mattilsynet 26.11.2026, 11 Monster Energy
    variants recalled for L-karnitin-L-tartrat, "et stoff som ikke er
    godkjent for bruk i energidrikker i Norge" — archived as
    "unknown: No matching hazard category" WITH Mattilsynet's own
    per-recall URL on the row.

    The register has published this class from CFIA all along (Cold Grind
    organic turmeric, "non-permitted colour", 2026-11-12), so the gap was
    a language gap, not a scope decision.
    """

    HAZARDS = [
        # Norwegian — the measured row, headline and body sentence.
        "11 varianter av Monster Energy i 500 ml bokser tilbakekalles på "
        "grunn av innhold av et ulovlig stoff",
        "inneholder stoffet L-karnitin-L-tartrat, et stoff som ikke er "
        "godkjent for bruk i energidrikker i Norge",
        "produktet inneholder et ulovlig tilsetningsstoff",
        # Danish / Swedish.
        "ulovligt stof i produktet",
        "otillåtet tillsatsämne i produkten",
        # The GENERIC shape, which was missing in every language including
        # English: no "additive" or "colour" noun anywhere.
        "contains an unapproved substance",
        "the product contains a substance not approved for use in food",
        "an unauthorised substance was found in the product",
        # Already covered before this fix — kept so a later edit that
        # removes them goes red here.
        "non-permitted colour",
        "additif non autorisé",
        "nicht zugelassener Zusatzstoff",
    ]

    @pytest.mark.parametrize("hazard", HAZARDS)
    def test_it_classifies_as_a_chemical_hazard(self, hazard):
        c = classify(pathogen="", reason=hazard, product="")
        assert c.verdict == "accept", (
            f"{hazard!r} classified {c.verdict}/{c.category}. An additive "
            f"or substance a regulator says is not approved for the food is "
            f"in the printed AFTS scope, and the register has published the "
            f"class since 2026-11-12. Add the wording to the chemical class "
            f"in pipeline/_publish_gate.py — pipeline/gap_finder/rules.py "
            f"imports it, so the two gates cannot drift."
        )

    def test_ordinary_prose_is_not_turned_into_a_chemical_hazard(self):
        """The negations above must not fire on approving wording."""
        for benign in ("the establishment is approved for use by the "
                       "competent authority",
                       "all additives are declared on the label"):
            c = classify(pathogen="", reason=benign, product="")
            assert c.category != "chemical", (
                f"{benign!r} classified as a chemical hazard on "
                f"{c.matched_term!r} — these are two-word negated forms "
                f"precisely so approving prose cannot match."
            )


# ── 4. THE STRUCTURAL INVARIANT BEHIND SHAPE 2 ────────────────────────────

def test_no_reject_branch_reads_more_of_the_row_than_the_accepts():
    """A reject must never see a field the accepts cannot.

    This is shape 2 stated as an invariant rather than as a row. If a
    future edit widens a reject's haystack — or narrows an accept's — the
    asymmetry returns and some real recall is thrown away on a field no
    accept branch was allowed to read. Expressed behaviourally: for any
    row, moving the hazard text between Reason and Product must not turn an
    accept into a reject.
    """
    hazard = "possible presence of pieces of metal"
    allergen_bearing_product = "fish fingers, 300 g"
    in_reason = classify(pathogen="fish", reason=hazard,
                         product=allergen_bearing_product)
    in_product = classify(pathogen="fish", reason="",
                          product=f"{allergen_bearing_product} — {hazard}")
    assert in_reason.verdict == in_product.verdict == "accept", (
        f"the same recall classified {in_reason.verdict} with its hazard in "
        f"Reason and {in_product.verdict} with it in Product. Which FIELD "
        f"the regulator's words landed in is a scraping accident, never a "
        f"scope decision (morning fix 2026-11-29)."
    )


# ── 5. THE VETO MUST NOT DEPEND ON SET ORDER ──────────────────────────────

class TestTheBareMaterialVetoIsOrderIndependent:
    """_contains_any returns the FIRST matching needle out of a SET.

    So a hazard text holding BOTH a bare material noun and an unambiguous
    foreign-matter term used to get a different verdict depending on hash
    order, which varies per process. Measured on "fremmedlegeme av metall"
    (2026-11-29). A vetoed bare word must fall back to the rest of the
    lexicon, not abandon the row.
    """

    #: Each names a foreign body with an unambiguous term AND carries a
    #: bare material noun. Every one must accept, whichever term matches.
    BOTH_TERMS = [
        "fremmedlegeme av metall",                      # no/da + bare metall
        "corpo estraneo: metallo",                      # it + bare metallo
        "cuerpo extraño de metal en el producto",        # es + bare metal
        "Fremdkörper aus Metall",                        # de + bare Metall
        "ciało obce - metalu",                          # pl + bare metalu
        "vreemd voorwerp van metaal",                   # nl + bare metaal
        "corps étranger en verre",                      # fr + bare verre
    ]

    @pytest.mark.parametrize("hazard", BOTH_TERMS)
    def test_the_unambiguous_term_survives_the_veto(self, hazard):
        c = classify(pathogen="", reason=hazard, product="")
        assert c.verdict == "accept" and c.category == "foreign_matter", (
            f"{hazard!r} classified {c.verdict}/{c.category} on "
            f"{c.matched_term!r}. It names a foreign body with a term that "
            f"is NOT a bare material, so the bare-material veto must fall "
            f"back to the rest of the lexicon rather than discard the row."
        )

    def test_the_veto_still_bites_when_only_a_bare_noun_is_present(self):
        """The fallback must not become a hole in the packaging guard."""
        for packaging in ("sold in a glass jar",
                          "packaged in a metal can",
                          "conditionné dans une boîte en métal"):
            c = classify(pathogen="", reason=packaging, product="")
            assert c.category != "foreign_matter", (
                f"{packaging!r} became a foreign-body recall. The only "
                f"foreign-matter term in it is a bare material noun with "
                f"no context word, so the veto must hold (audit "
                f"2026-06-26)."
            )


# ── 6. A DISTRIBUTION DATE IS NOT A STALE PAGE ────────────────────────────

class TestADistributionDateDoesNotBlockPromotion:
    """merge_master._check_date_consistency exists to catch today's date
    stamped on an ARCHIVED page. It read every dated phrase in Notes as
    evidence of that — including the thing recall notices say most often:
    how long the product had been on sale.

    The row that found it: the operator row for FDA's PRE-FORMANCE BLACK
    recall (undeclared DMAA, FDA publish date 27 Nov 2026), refused
    because its verification note quotes the FDA's own sentence
    "distributed to consumers across the United States through
    AdvancedSupps.com ... beginning May 6, 2023". It was refused SILENTLY:
    promote_approved appends no reason on this path.
    """

    def _check(self, date, notes):
        from pipeline.merge_master import _check_date_consistency
        return _check_date_consistency({"Date": date, "Notes": notes})

    #: Each quotes an old date in a DISTRIBUTION or SALE context. None is
    #: evidence of a stale page, so none may block a promotion.
    DISTRIBUTION = [
        "distributed to consumers across the United States through "
        "AdvancedSupps.com and its physical retail location, beginning "
        "May 6, 2023.",
        "the product had been on sale since 14 March 2023",
        "sold in stores from 02 February 2022 until the recall",
        "commercialisé du 13 March 2024 au 05 May 2026",
        "produced on 11 June 2023 at the firm's own plant",
    ]

    @pytest.mark.parametrize("notes", DISTRIBUTION)
    def test_it_does_not_refuse_the_row(self, notes):
        assert self._check("2026-11-27", notes) is None, (
            f"the date-consistency gate refused a row whose Notes quote a "
            f"distribution or production date: {notes!r}. That gate looks "
            f"for a PUBLICATION date older than the row, which is the "
            f"stale-page signal; how long a product was on sale is "
            f"ordinary recall prose and is often years (morning fix "
            f"2026-11-29)."
        )

    #: The gate must still bite on an UNQUALIFIED old date — that is the
    #: archived-page signal it was written for (audit 2026-05-06).
    STALE = [
        "page dated 12 March 2021 with no other date on it",
        "notice published 2022-04-05",
        "the alert carries Jan 3, 2023 at the top",
    ]

    @pytest.mark.parametrize("notes", STALE)
    def test_it_still_refuses_an_unqualified_old_date(self, notes):
        assert self._check("2026-11-27", notes) is not None, (
            f"the date-consistency gate let through {notes!r}. The "
            f"2026-11-29 distribution-context skip must be narrow: the "
            f"context word has to sit just before the date, so an "
            f"unqualified old date still trips the gate."
        )

    def test_a_row_within_one_year_still_passes(self):
        """The original tolerance is unchanged."""
        assert self._check("2026-11-27", "notice published 2025-12-01") is None


def test_a_gate_passing_row_that_does_not_promote_is_named():
    """promote_gate_passing must print the rows it lost.

    It prints "pass the full publish gate: N" from its OWN gate run, then
    hands them to promote_approved, which applies further guards and
    appends a reason for some and NOTHING for others. On 2026-11-29 the
    FDA row above was reported as passing, promoted 0, and said nothing.
    The silence is the half that hides the next one.
    """
    src = (ROOT / "pipeline" / "promote_gate_passing.py").read_text()
    assert "passed this script's publish gate" in src, (
        "promote_gate_passing no longer reports the rows that passed its "
        "gate and were not promoted. Without that line a verified recall "
        "can be dropped between the two gates in total silence "
        "(morning fix 2026-11-29)."
    )
