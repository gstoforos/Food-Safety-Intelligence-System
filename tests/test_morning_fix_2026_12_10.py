# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-10 — the three motif shapes, and the re-issue.

FAULT 1 — THREE REASON WORDINGS THE RAPPELCONSO TRANSLATOR COULD NOT REACH
--------------------------------------------------------------------------
The whole of today's publication batch — five rows, promoted into Recalls
at 04:27 UTC by the offline promoter, which has no model — arrived in
French. Three of the five carried a Reason that
``scrapers/europe_eu/rappelconso.py`` translates at emit time and simply
had no pattern for:

  "Présence Listeria monocytogenes"            (fiche 24321)
      The generic *présence* pattern REQUIRED "de"/"d'". This is the
      identical miss found for *détection*/*découverte* on 2026-09-16,
      whose note says in as many words that "`de`/`d'` is OPTIONAL after
      détection / découverte". The présence half of the same shape stayed
      broken for three months. One source, one table, two verbs: when a
      French elision is made optional for one head word, every head word
      in the table needs the same question asked of it. That is why this
      file asserts the OPTIONAL-``de`` form for *every* head word in the
      table rather than only the one that failed today.

  "Listeria monocytogenes détectée - < 10 ufc / g"   (fiche 24324)
      A PATHOGEN-FIRST motif: the organism leads, the verb follows. Every
      pattern in the table was anchored on a French head word, so none
      could reach it at all.

  "Suite à la présence de la Salmonella spp. (agent responsable de la
   salmonellose)"                                    (fiche 24265)
      Two gaps in one string: an unknown "Suite à la …" lead-in on a table
      anchored at ``^``, and a DEFINITE ARTICLE after the elision — so
      even a matching pattern would have emitted "Presence of **la**
      Salmonella spp.".

IDEMPOTENCY IS THE RISK THE FIX CARRIES, not the patterns themselves.
``(?i)pr[ée]sence`` also matches the ENGLISH "Presence", so the moment
``de`` became optional the generic rule could re-fire on its own output
and emit "Presence of of Listeria monocytogenes". The ``(?!of\\s)`` guard
is what prevents it, and it is the same guard the détection rules carry.
Every new rule is asserted here against its own output.

FAULT 2 — A RE-ISSUED FICHE IS NOT A SECOND RECALL
--------------------------------------------------
Of those five rows, one was not a new recall. Fiche 24321 prints "Fiche
réf. 2026-12-0086 • Version 2"; fiche 24314, published yesterday, prints
"Fiche réf. 2026-12-0086 • Version 1". Read on 2026-12-10, the two fiches
agree on GTIN (0207648000000), the selling-period Lot line, the
Conditionnement, the Distributeur, the Origine and the Motif. One recall,
two fiche numbers, two published rows, both counted in W50.

Identity in this register is URL-primary (``merge_master._dedup_key``) and
RappelConso gives a re-issued notice a NEW fiche number while keeping its
own "Fiche réf." reference, so the second row was invisible to every gate.
The near-duplicate rule missed it too: the version-2 row arrived with its
Product in French while the version-1 row had already been translated, so
the two strings no longer looked alike.

THE DEDUP KEY IS NOT CHANGED HERE and this file does not pretend it was —
persisting the fiche reference (the scraper probes it in
``RappelConso.REF_FIELDS`` and discards it) and keying identity on it
changes the dedup rule for the register's largest single source, which is
George's decision and not one morning's. What is asserted is the DATA
outcome: the recall is published exactly once, on its Version 1 row, with
the version-2 fiche recorded, and the version-2 URL carries an archive
verdict so the next scrape cannot publish it a third time.
"""
from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

SCRAPER = ROOT / "scrapers" / "europe_eu" / "rappelconso.py"
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
RECALLS_JSON = ROOT / "docs" / "data" / "recalls.json"

KEEP_URL = "https://rappel.conso.gouv.fr/fiche-rappel/24314/interne"
DUP_URL = "https://rappel.conso.gouv.fr/fiche-rappel/24321/interne"


def _mod():
    if not SCRAPER.exists():                                # pragma: no cover
        pytest.skip("rappelconso scraper not present")
    spec = importlib.util.spec_from_file_location("_rc_tmf_1210", SCRAPER)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["_rc_tmf_1210"] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def translate():
    return _mod()._translate_reason_fr_to_en


# ── FAULT 1: the three motifs ────────────────────────────────────────────
TODAYS_MOTIFS = (
    ("Présence Listeria monocytogenes",
     "Presence of Listeria monocytogenes"),
    ("Listeria monocytogenes détectée - < 10 ufc / g",
     "Listeria monocytogenes detected - < 10 CFU/g"),
    ("Suite à la présence de la Salmonella spp. "
     "(agent responsable de la salmonellose)",
     "Following the presence of Salmonella spp. "
     "(the agent responsible for salmonellosis)"),
)


@pytest.mark.parametrize("fr,en", TODAYS_MOTIFS)
def test_each_motif_published_in_french_today_now_translates(translate, fr, en):
    assert translate(fr) == en


@pytest.mark.parametrize("fr,_en", TODAYS_MOTIFS)
def test_each_new_rule_is_idempotent_on_its_own_output(translate, fr, _en):
    once = translate(fr)
    assert translate(once) == once, (
        f"translating {once!r} again changed it to {translate(once)!r}. "
        f"A motif is translated at emit time and again by any repair that "
        f"re-runs the translator, so a rule that re-fires on its own "
        f"English output doubles a word in the register.")


def test_no_article_survives_the_elision(translate):
    """"de la Salmonella" must not become "of la Salmonella"."""
    for fr in ("Présence de la Salmonella spp.",
               "Présence du Listeria monocytogenes",
               "Présence des salmonelles",
               "Présence de l'histamine"):
        out = translate(fr)
        assert not re.search(r"\bof\s+(la|le|les|l'|du|des)\b", out), \
            f"{fr!r} -> {out!r} carries a French article into the English"
        assert out.lower().startswith("presence of "), f"{fr!r} -> {out!r}"


def test_an_already_english_reason_is_left_alone(translate):
    """The guard that makes the optional `de` safe."""
    for en in ("Presence of Listeria monocytogenes",
               "Presence of Salmonella spp.",
               "Possible presence of Salmonella",
               "Detection of E. coli STEC",
               "Listeria monocytogenes detected - < 10 CFU/g",
               "Following the presence of Salmonella spp."):
        assert translate(en) == en, (
            f"{en!r} is already English and was rewritten to "
            f"{translate(en)!r} — the (?!of\\s) guard is missing or the "
            f"French participle pattern matches the English one.")


def test_the_wordings_that_already_worked_still_work(translate):
    """The 2026-09-16 and earlier cases, so this pass cannot regress them."""
    for fr, en in (
        ("Présence de Listeria monocytogenes",
         "Presence of Listeria monocytogenes"),
        ("Présence possible de salmonelles", "Possible presence of Salmonella"),
        ("Détection salmonelle", "Detection of Salmonella"),
        ("Détection de E. coli STEC sur un produit découpé par un magasin",
         "Detection of E. coli STEC on a product cut in store"),
        ("Non-conformité microbiologique", "Microbiological non-conformity"),
    ):
        assert translate(fr) == en


def test_every_presence_head_accepts_the_elision_both_ways(translate):
    """THE LESSON, not just today's instance.

    `de` was optional for détection and découverte and mandatory for
    présence, and that asymmetry cost three months and a Tier-1 row. Each
    head word in the table must translate its motif with AND without the
    elision."""
    heads = ("Présence", "Détection", "Découverte")
    for head in heads:
        with_de = translate(f"{head} de Listeria monocytogenes")
        without = translate(f"{head} Listeria monocytogenes")
        assert "Listeria monocytogenes" in with_de
        assert "listeria" not in with_de.lower().replace(
            "listeria monocytogenes", "")
        assert without != f"{head} Listeria monocytogenes", (
            f"{head!r} without the elision was left untranslated: "
            f"{without!r}. This is the 2026-09-16 shape.")
        assert not re.search(r"[Pp]r[ée]sence|[Dd][ée]tection|[Dd]écouverte",
                             without) or without[0].isupper()


def test_the_french_cfu_abbreviation_becomes_a_unit(translate):
    assert translate("Listeria monocytogenes détectée - 25 ufc / g") == \
        "Listeria monocytogenes detected - 25 CFU/g"
    assert "CFU/ml" in translate("Présence de Listeria - 10 ufc / ml")


def test_an_unknown_french_motif_is_still_left_alone(translate):
    """The translator must stay narrow: it may never invent meaning."""
    odd = "Risque de corps étranger de type verre"
    assert translate(odd) == odd


# ── FAULT 2: the register itself ─────────────────────────────────────────
def _recalls():
    import openpyxl
    if not XLSX.exists():                                   # pragma: no cover
        pytest.skip("no workbook")
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    rows = list(wb["Recalls"].values)
    hdr = [str(h) for h in rows[0]]
    out = [dict(zip(hdr, r)) for r in rows[1:] if any(r)]
    wb.close()
    return out


def _sheet(name):
    import openpyxl
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    if name not in wb.sheetnames:                           # pragma: no cover
        wb.close()
        pytest.skip(f"{name} not present")
    rows = list(wb[name].values)
    hdr = [str(h) for h in rows[0]]
    out = [dict(zip(hdr, r)) for r in rows[1:] if any(r)]
    wb.close()
    return out


def _by_url(rows, url):
    return [r for r in rows
            if str(r.get("URL") or "").strip().lower() == url.lower()]


def test_the_reissued_fiche_is_published_exactly_once():
    rows = _recalls()
    assert len(_by_url(rows, KEEP_URL)) == 1, (
        "the Version 1 row (fiche 24314) must stay published — 08/12/2026 "
        "is when this recall was first published and that is the date the "
        "daily, weekly and monthly windows key on.")
    assert _by_url(rows, DUP_URL) == [], (
        "fiche 24321 is 'Fiche réf. 2026-12-0086 • Version 2' of the recall "
        "published under fiche 24314. Both fiches were read on 2026-12-10 "
        "and agree on GTIN 0207648000000, the Lot line, Conditionnement, "
        "Distributeur, Origine and Motif. Publishing both counts one recall "
        "twice and inflates W50.")


def test_the_surviving_row_records_the_version_it_absorbed():
    """A removal nobody can trace is worse than the duplicate."""
    row = _by_url(_recalls(), KEEP_URL)[0]
    notes = str(row.get("Notes") or "")
    assert "2026-12-0086" in notes and "Version 2" in notes, (
        "the surviving row must name the fiche reference and the version it "
        "absorbed, so the removal can be traced from the register alone.")
    assert DUP_URL in notes, "the version-2 fiche URL must be on the row"


def test_the_removed_version_carries_an_archive_verdict():
    """What stops tomorrow's scrape publishing it a third time."""
    arch = [r for r in _sheet("Rejected")
            if str(r.get("URL") or "").strip().lower() == DUP_URL.lower()]
    assert arch, (
        "fiche 24321 left Recalls with no verdict anywhere. The next scrape "
        "of that fiche has nothing to stop it re-publishing the recall.")
    verdict = " ".join(str(r.get(c) or "") for r in arch
                       for c in ("RejectReason", "Notes", "Reason")).lower()
    assert "duplicate" in verdict, (
        "the archive row must say WHICH copy wins, in the vocabulary "
        "tests/test_a_recall_is_not_both_published_and_rejected.py reads: "
        f"got {verdict[:160]!r}")


def test_todays_four_translated_rows_kept_the_regulators_own_wording():
    """The dashboard shows the original on hover and searches it."""
    want = {"24319": False, "24326": False, "24324": True, "24265": True}
    rows = _recalls()
    for fiche, reason_too in want.items():
        hit = [r for r in rows
               if f"/fiche-rappel/{fiche}/" in str(r.get("URL") or "").lower()]
        assert len(hit) == 1, f"fiche {fiche}: {len(hit)} rows"
        notes = str(hit[0].get("Notes") or "")
        assert "[original product:" in notes, (
            f"fiche {fiche}: Product was translated with no "
            f"[original product: …] kept in Notes")
        if reason_too:
            assert "[original Reason (fr):" in notes, (
                f"fiche {fiche}: Reason was translated with no "
                f"[original Reason (fr): …] kept in Notes")


def test_the_json_mirror_dropped_the_duplicate_too():
    """The dashboard reads the mirror, not the workbook."""
    if not RECALLS_JSON.exists():                           # pragma: no cover
        pytest.skip("no mirror")
    rows = json.loads(RECALLS_JSON.read_text("utf-8"))
    dup = [r for r in rows
           if str(r.get("URL") or "").strip().lower() == DUP_URL.lower()]
    assert dup == [], (
        "the duplicate is gone from the workbook but still in "
        "docs/data/recalls.json, which is what advfood.tech/fsis-recalls "
        "reads — the dashboard would still show the recall twice.")
