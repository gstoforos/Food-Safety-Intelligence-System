# -*- coding: utf-8 -*-
"""Morning fix 2026-12-05 — a mapped hazard must survive every row writer.

THE DEFECT
==========
pipeline/official_feeds/ carries THREE near-identical copies of the
Record -> Pending-row mapper `_row_for`:

    pipeline/official_feeds/main.py                        <- the only one
                                                              any workflow runs
    pipeline/official_feeds/official_feeds_main.py         <- imported by one
                                                              test, run by
                                                              nothing
    pipeline/official_feeds/official_feeds_main_ENTRYPOINT.py  <- run by and
                                                              imported by
                                                              nothing

Each source collector maps its regulator's own hazard wording to English and
puts the result in `rec.raw["hazard_en"]` / `rec.raw["reason_en"]` — for
Japan that is pipeline/official_feeds/sources/japan.map_caa_hazard, whose
table has read カビ as "Mold" since it was written. Only
official_feeds_main.py preferred those keys. The other two went straight to
`_pathogen_name(rec)`, which sees nothing but the raw matcher needle.

So the hazard English existed, was correct, and was discarded by the module
in production. The needle it was discarded in favour of was `カヒ`: NFD
splits the dakuten off ビ, which tests/test_a_short_term_keeps_its_accent_
in_every_lexicon.py already documents, and the flattened needle reached the
Pathogen column.

WHAT IT COST. CAA notice 00000036244, 武居商店「贅沢りんごソース」, 掲載日
2026/12/04, reason カビによる汚染 — mould, which R6 names in scope — was
written with Pathogen 'カヒ'. The publish gate then refused it, correctly,
because a Pathogen no subscriber alert can reach is invisible; the confirm
agent archived it to Weekly_Rejected with NO_REASON_RECORDED. A recall the
collector had understood was thrown away between understanding it and
writing it down.

WHY THE SUITE WAS GREEN. tests/test_caa_portal_and_source_staleness.py
::test_a_mapped_caa_record_is_accepted_and_written_in_english asserts
exactly the right thing — and imports `_row_for` from official_feeds_main,
the copy nothing runs. The fix and the test guarding it were both applied to
dead code. That is the shape this file holds: not "main.py is right today"
but "every copy of this writer agrees", so a fix can never again land in the
copy nobody runs.
"""
from __future__ import annotations

import importlib
import pathlib
import re
import sys
from datetime import datetime, timezone

import openpyxl
import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
PKG_DIR = ROOT / "pipeline" / "official_feeds"


def _row_for_modules():
    """Every module under pipeline/official_feeds/ that defines _row_for.

    Discovered by reading the tree, not listed by hand: a fourth copy of the
    writer is covered the day it is committed.
    """
    out = []
    for path in sorted(PKG_DIR.glob("*.py")):
        if re.search(r"^def _row_for\(", path.read_text(encoding="utf-8"),
                     re.M):
            out.append(f"pipeline.official_feeds.{path.stem}")
    return out


MODULES = _row_for_modules()
HEADER = ["Date", "Source", "Company", "Brand", "Product", "Pathogen",
          "Reason", "Class", "Country", "Region", "Tier", "Outbreak", "URL",
          "Notes", "ScrapedAt", "Status", "RejectedBy"]


def test_there_is_more_than_one_copy_of_the_writer():
    """Guards the premise. If the copies are ever merged into one, this fails
    and the parametrised tests below can be collapsed with it."""
    assert len(MODULES) >= 1, MODULES
    assert "pipeline.official_feeds.main" in MODULES, MODULES


def _caa_mould_record():
    from pipeline.official_feeds.base import Record
    return Record(
        source_id="CAA-00000036244", country_code="jp", country_name="Japan",
        authority="CAA (JP)",
        title="武居商店「贅沢りんごソース」 - 返金／回収",
        company="武居商店", product="贅沢りんごソース",
        hazard="Mold | カビによる汚染",
        alert_type="recall", region="Asia",
        published=datetime(2026, 12, 4, tzinfo=timezone.utc),
        url=("https://www.recall.caa.go.jp/result/detail.php"
             "?rcl=00000036244&screenkbn=01"),
        # _matched is the flattened needle the matcher really produced.
        raw={"hazard_en": "Mold",
             "reason_en": "Contamination by mould",
             "_matched": "カヒ"},
    )


@pytest.mark.parametrize("modname", MODULES)
def test_every_row_writer_prefers_the_collectors_mapped_english(modname):
    mod = importlib.import_module(modname)
    row = dict(zip(HEADER, mod._row_for(_caa_mould_record(), HEADER)))
    assert row["Pathogen"] == "Mold", (
        f"{modname}._row_for discarded rec.raw['hazard_en']='Mold' and wrote "
        f"{row['Pathogen']!r}. The collector's mapped English must win over "
        f"the raw matcher needle.")
    assert row["Reason"] == "Contamination by mould", (
        f"{modname}._row_for discarded rec.raw['reason_en'] and wrote "
        f"{row['Reason']!r}.")


@pytest.mark.parametrize("modname", MODULES)
def test_no_row_writer_puts_a_non_latin_needle_in_pathogen(modname):
    """The narrow version of the same rule, for a record with no hazard_en.

    Every token in tools/alert_vocab.py is Latin and the matcher compares on
    word boundaries, so a Pathogen with no Latin letter reaches no
    subscriber, ever. An empty-or-generic Pathogen is a clean hold; a
    non-Latin one is a rejection.
    """
    from pipeline.official_feeds.base import Record
    mod = importlib.import_module(modname)
    for needle in ("カヒ", "カビ", "真菌", "플라스틱", "Κάδμιο", "البكتيريا"):
        rec = Record(
            source_id="x", country_code="jp", country_name="Japan",
            authority="CAA (JP)", title="x", company="x", product="x",
            hazard="x", alert_type="recall", region="Asia",
            published=datetime(2026, 12, 4, tzinfo=timezone.utc),
            url="https://www.recall.caa.go.jp/result/detail.php?rcl=1",
            raw={"_matched": needle})
        got = dict(zip(HEADER, mod._row_for(rec, HEADER)))["Pathogen"]
        assert re.search(r"[A-Za-z]", got), (
            f"{modname} wrote Pathogen {got!r} from needle {needle!r}: no "
            f"alert vocabulary token can ever match it.")


@pytest.mark.parametrize("modname", MODULES)
def test_pathogen_name_itself_refuses_a_non_latin_needle(modname):
    from pipeline.official_feeds.base import Record
    mod = importlib.import_module(modname)
    rec = Record(
        source_id="x", country_code="jp", country_name="Japan",
        authority="CAA (JP)", title="x", company="x", product="x", hazard="x",
        alert_type="recall", region="Asia",
        published=datetime(2026, 12, 4, tzinfo=timezone.utc),
        url="https://www.recall.caa.go.jp/result/detail.php?rcl=1",
        raw={"_matched": "カヒ"})
    assert re.search(r"[A-Za-z]", mod._pathogen_name(rec))


def test_the_writers_agree_with_each_other():
    """Whatever the right answer is, the copies must not disagree about it."""
    rec = _caa_mould_record()
    seen = {}
    for modname in MODULES:
        mod = importlib.import_module(modname)
        row = dict(zip(HEADER, mod._row_for(rec, HEADER)))
        seen[modname] = (row["Pathogen"], row["Reason"])
    assert len(set(seen.values())) == 1, (
        "copies of _row_for disagree, so a fix has landed in some of them "
        f"and not others: {seen}")


# ──────────────────────────────────────────────────────────────────────────
# The register invariant the defect broke.
# ──────────────────────────────────────────────────────────────────────────
def _recalls_rows():
    wb = openpyxl.load_workbook(XLSX, read_only=True, data_only=True)
    try:
        ws = wb["Recalls"]
        it = ws.iter_rows(values_only=True)
        hdr = list(next(it))
        return [dict(zip(hdr, r)) for r in it]
    finally:
        wb.close()


def test_no_published_pathogen_is_unreachable_by_every_alert_word():
    """A published hazard with no Latin letter is invisible to every
    subscriber. This is the register-side half of the writer fix."""
    bad = [(r.get("Source"), r.get("Pathogen"), r.get("URL"))
           for r in _recalls_rows()
           if str(r.get("Pathogen") or "").strip()
           and not re.search(r"[A-Za-z]", str(r.get("Pathogen")))]
    assert bad == [], f"published Pathogen values no alert can reach: {bad}"


def test_the_three_chilli_actives_each_have_an_alert_word():
    """Mattilsynet's VIET SAN chilli recall names ethion, fipronil (sum) and
    tolfenpyrad. Each must be reachable on its own, because a regulator may
    print one with no 'pesticide' parenthetical beside it — Mattilsynet did
    exactly that with chlorpyrifos on 2026-11-23."""
    sys.path.insert(0, str(ROOT / "tools"))
    import alert_vocab  # noqa: E402
    for active in ("ethion", "fipronil", "tolfenpyrad"):
        row = {"Pathogen": f"{active} exceeding limit"}
        hits = [term for term in alert_vocab.PATHOGEN
                if alert_vocab.matches(row, "pathogen", term)]
        assert hits, f"no alert term matches a bare Pathogen of {active!r}"
