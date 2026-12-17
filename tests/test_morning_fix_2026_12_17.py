# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-17 — what must not come back.

The pass is written up in tools/repair_2026_12_17.py. These tests hold the
four things that went wrong, each at the level it went wrong at: the
substring test in the code, the rows it let back in, the hazard that was
copied from the wrong recall, and the row that cited a page about something
else.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"

LIVE_SHEETS = ("Recalls", "Pending", "Weekly_Review")
ARCHIVE_SHEETS = ("Weekly_Rejected", "Rejected")


def _sheet(name: str) -> pd.DataFrame:
    return pd.read_excel(XLSX, sheet_name=name)


def _blob(row) -> str:
    return " | ".join(str(x) for x in row.values)


# ── 1. THE SUBSTRING TEST ──────────────────────────────────────────────────
# A retired verdict OPENS A BRACKET with the word. The same word later inside
# a dated note is that note's prose about the recall and retires nothing.

PROSE = (
    "[morning fix 2026-12-10: SUPERSEDED — duplicate, and the published copy "
    "wins. RappelConso re-issued fiche réf. 2026-12-0086 as Version 2 under "
    "fiche number 24321; Version 1 is published under fiche 24314]",
    "[morning fix 2026-10-28: SUPERSEDED — duplicate_language_copy. One "
    "language copy of AESAN alert 2026_72]",
    "[RESOLVED morning fix 2026-12-03 — NOT superseded: the row stands]",
    "[morning fix 2026-11-22: the SUPERSEDED marker of 2026-11-20 on this row "
    "was written by promote_gate_passing]",
    "[see RejectReason: SUPERSEDED 2026-10-29]",
    "It is NOT superseded and NOT a duplicate of the April salame recall",
    # bracket-initial but UNDATED, and a duplicate verdict: AESAN's nine
    # language copies of alert 2026_75 are all stamped this way.
    "[SUPERSEDED — duplicate_language_copy of AESAN alert 2026_72, which is "
    "already published in Recalls]",
)

MARKERS = (
    "[SUPERSEDED 2026-10-11 — the defect named in this row's Notes is repaired]",
    "[SUPERSEDED review 2026-11-30c — George approved this recall]",
    "[SUPERSEDED operator review 2026-11-19e — row repaired from the AESAN page]",
    "[SUPERSEDED morning-fix 2026-11-10 — the rejection ground is contradicted]",
    "earlier notes [SUPERSEDED 2026-11-27 — the verdict quoted below refused it]",
)


@pytest.mark.parametrize("text", PROSE)
def test_prose_use_of_the_word_retires_nothing(text):
    from pipeline.merge_master import _carries_superseded_marker
    assert _carries_superseded_marker(text) is False, text[:70]


@pytest.mark.parametrize("text", MARKERS)
def test_the_retirement_marker_is_still_read(text):
    from pipeline.merge_master import _carries_superseded_marker
    assert _carries_superseded_marker(text) is True, text[:70]


def test_no_live_code_path_reads_the_bare_word():
    """The two call sites must go through the marker helper, not a substring.

    Both sites read ``"superseded" in <text>.lower()`` before today. If either
    is reintroduced, a prose note retires a verdict again and 24321 comes back
    for a fourth time.
    """
    src = (ROOT / "pipeline" / "merge_master.py").read_text(encoding="utf-8")
    body = "\n".join(line for line in src.splitlines()
                     if not line.lstrip().startswith("#"))
    offenders = re.findall(r'"superseded"\s+in\s+[^\n]*\.lower\(\)', body)
    assert offenders == [], offenders


def test_the_verdicts_that_must_keep_barring_their_url_still_do():
    """Measured 2026-12-17: 18 archive rows stop counting as retired.

    Every one of them is a verdict about the REGISTER (a duplicate, a language
    copy, a non-food) or an explicit "NOT superseded", so every one must keep
    barring its URL. Asserted on the live archives rather than on a fixture,
    because the point is that these particular rows are barred.
    """
    from pipeline.merge_master import _carries_superseded_marker
    must_stay_barred = (
        "aesan.gob.es/eu/alertas/2026_72",
        "aesan.gob.es/en/alertas/2026_72",
        "aesan.gob.es/ca/alertas/2026_72",
        "aesan.gob.es/en/alertas/2026_74",
        "aesan.gob.es/gl/alertas/2026_75",
        "aesan.gob.es/ca/alertas/2026_75",
        "aesan.gob.es/va/alertas/2026_75",
        "aesan.gob.es/eu/alertas/2026_75",
        "thencc.org.za/product-safety-recalls-3180-honda-accord-and-civic-vehicles",
        "rappel.conso.gouv.fr/fiche-rappel/24321",
    )
    seen = {k: False for k in must_stay_barred}
    for name in ARCHIVE_SHEETS:
        df = _sheet(name)
        if "URL" not in df.columns:
            continue
        for _, row in df.iterrows():
            url = str(row.get("URL") or "").lower()
            for key in must_stay_barred:
                if key not in url:
                    continue
                seen[key] = True
                assert not _carries_superseded_marker(_blob(row)), (
                    f"{name}: {key} reads as a retired verdict again")
    assert all(seen.values()), [k for k, v in seen.items() if not v]


# ── 2. THE ROWS THE HOLE PUT BACK ──────────────────────────────────────────

def test_fiche_24321_is_not_published():
    """Removed 12-10, removed 12-13, re-promoted 12-14. Not a fourth time."""
    urls = _sheet("Recalls")["URL"].astype(str)
    assert not urls.str.contains("/fiche-rappel/24321/", case=False).any()


def test_fiche_2026_12_0086_is_published_exactly_once():
    urls = _sheet("Recalls")["URL"].astype(str).str.lower()
    both = urls.str.contains("/fiche-rappel/24314/") | urls.str.contains("/fiche-rappel/24321/")
    assert int(both.sum()) == 1, "fiche réf. 2026-12-0086 is published twice"


def test_the_json_mirror_dropped_the_duplicate_too():
    """The dashboard reads recalls.json, not the workbook."""
    rows = json.loads(JSON.read_text(encoding="utf-8"))
    rows = rows if isinstance(rows, list) else rows.get("recalls", [])
    hits = [r for r in rows
            if "/fiche-rappel/24321/" in str(r.get("URL", "")).lower()]
    assert hits == [], "the duplicate is still in docs/data/recalls.json"


def test_the_vehicle_is_in_no_live_sheet():
    for name in LIVE_SHEETS:
        df = _sheet(name)
        if "URL" not in df.columns:
            continue
        urls = df["URL"].astype(str).str.lower()
        assert not urls.str.contains("honda-accord-and-civic-vehicles").any(), name


# ── 3. THE HAZARD COPIED FROM THE WRONG RECALL ─────────────────────────────

def test_the_pufferfish_recall_names_the_toxin_not_a_foreign_body():
    """CAA 00000036298 recalls pufferfish; its hazard is the toxin.

    CAA 00000036302 recalls dried whitebait with a suspected juvenile
    pufferfish IN it, which is a foreign body. The second row's classification
    was on the first row. Both authority pages were read on 2026-12-17.
    """
    df = _sheet("Recalls")
    urls = df["URL"].astype(str)
    toxin = df[urls.str.contains("rcl=00000036298")]
    assert len(toxin) == 1
    assert "tetrodotoxin" in str(toxin.iloc[0]["Pathogen"]).lower()
    assert "foreign material" not in str(toxin.iloc[0]["Pathogen"]).lower()

    body = df[urls.str.contains("rcl=00000036302")]
    assert len(body) == 1
    assert "foreign material" in str(body.iloc[0]["Pathogen"]).lower()


def test_every_published_hazard_is_reachable_by_an_alert():
    """Including the one added today — a hazard no alert reaches is invisible."""
    from pipeline._publish_gate import _unreachable_hazard_blockers
    df = _sheet("Recalls")
    bad = []
    for _, row in df.iterrows():
        if _unreachable_hazard_blockers(row.to_dict()):
            bad.append((str(row.get("Source")), str(row.get("Pathogen"))))
    assert bad == [], bad[:8]


# ── 4. THE ROW THAT CITED A PAGE ABOUT SOMETHING ELSE ──────────────────────

def test_the_finnish_composite_is_not_published():
    """Its page is a 14.11.2025 plastic-in-potatoes recall, read 2026-12-17.

    It reached Recalls this morning only because enrich_pending_offline
    canonicalises its bare 'Lead exceeding limit' to 'Lead (heavy metal)',
    which clears the one gate that was holding it. It is archived on the
    page's own text, before the promoter runs.
    """
    mark = "maustetut-kermaperunat-pussi-saattaa-sisaltaa-muovinpaloja"
    for name in LIVE_SHEETS:
        df = _sheet(name)
        if "URL" not in df.columns:
            continue
        assert not df["URL"].astype(str).str.lower().str.contains(mark).any(), name


def test_no_published_reason_passes_off_a_batch_number_as_a_recall_id():
    """The tell that found it: 'Recall ID 6171' was the page's batch line."""
    df = _sheet("Recalls")
    reasons = df["Reason"].fillna("").astype(str)
    fi = df[df["Source"].astype(str).str.contains("Ruokavirasto", na=False)]
    offenders = [str(r["Reason"])[:80] for _, r in fi.iterrows()
                 if re.search(r"recall id\s*\d+", str(r["Reason"] or ""), re.I)]
    assert offenders == [], offenders


# ── 5. THE DETECTOR WORDS ADDED TODAY ──────────────────────────────────────

def test_the_potato_words_flag_the_defective_row_and_nothing_else():
    from pipeline._language import product_needs_english
    assert product_needs_english(
        "pommes de terre de consommation - 5 kg - eco +") is True
    assert product_needs_english("Table potatoes, 5 kg — Eco+") is False
    # the four already-correct rows that keep the French inside brackets
    assert product_needs_english(
        "Apple and pear juice, 1 L bottle (Jus de pomme poire 1L), "
        "GTIN 3770009509015") is False


def test_no_live_row_carries_a_cleanup_stamp():
    """Live means what the dashboard shows: the JSON mirror and Pending.

    Weekly_Review is a snapshot slice that rebase_and_verify rebuilds from
    Recalls, so it is not asserted here — the same scope
    tests/test_morning_fix_2026_12_13.py uses.
    """
    rows = json.loads(JSON.read_text(encoding="utf-8"))
    rows = rows if isinstance(rows, list) else rows.get("recalls", [])
    stamped = [(str(r.get("Date"))[:10], str(r.get("Product"))[:50])
               for r in rows
               if re.search(r"\[needs cleanup:", str(r.get("Notes") or ""))]
    assert stamped == [], stamped[:10]

    pend = _sheet("Pending")
    if "Notes" in pend.columns:
        notes = pend["Notes"].fillna("").astype(str)
        left = pend[notes.str.contains(r"\[needs cleanup:", regex=True)]
        assert left.empty, [str(r.get("Product"))[:50]
                            for _, r in left.iterrows()]
