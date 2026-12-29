"""Morning fix 2026-12-29 — the five defects of the day, held in place.

Each test names the row that found the defect, so a later pass can tell a
regression from a new case.
"""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"

LIVE_SHEETS = ("Recalls", "Weekly_Review", "Pending")


@pytest.fixture(scope="module")
def wb():
    return openpyxl.load_workbook(XLSX, read_only=True)


def _rows(wb, name):
    ws = wb[name]
    it = ws.iter_rows(values_only=True)
    h = next(it)
    return [dict(zip(h, r)) for r in it]


# ── 1. the enricher reads the hazard in the regulator's own language ────
#
# BLV (CH) 2026-12-22, "Cinnamon Powder der Marke TRS": Pathogen empty for
# four days while its own Notes said "wegen eines erhoehten Blei-Gehalts
# ueber dem gesetzlichen Hoechstgehalt".
@pytest.mark.parametrize("text,expected", [
    ("BARKAT CASH + CARRY GmbH ruft das Produkt «Cinnamon Powder der Marke "
     "TRS» wegen eines erhöhten Blei-Gehalts über dem gesetzlichen "
     "Höchstgehalt zurück", "Lead (heavy metal)"),
    ("ein zu hoher Bleigehalt nachgewiesen", "Lead (heavy metal)"),
    ("Piombo oltre i limiti di legge", "Lead (heavy metal)"),
    ("niveles elevados de plomo", "Lead (heavy metal)"),
    ("kan innehålla kadmium", "Cadmium (heavy metal)"),
    ("erhöhte Quecksilberwerte im Thunfisch", "Mercury (heavy metal)"),
    ("Arsen über dem Grenzwert", "Arsenic (heavy metal)"),
])
def test_the_enricher_reads_the_metal_in_the_regulators_language(text, expected):
    from pipeline.enrich_pending_offline import infer_pathogen
    got, why = infer_pathogen({"Reason": text})
    assert got == expected, (text, got, why)


def test_the_german_verb_bleiben_is_not_lead():
    """`\\bblei\\b` is anchored so "bleibt"/"bleiben" cannot match it."""
    from pipeline.enrich_pending_offline import infer_pathogen
    for text in ("Das Produkt bleibt im Handel und wird nicht zurückgerufen",
                 "Die Ware bleiben im Regal", "Bleistifte sind kein "
                 "Lebensmittel"):
        got, _ = infer_pathogen({"Reason": text})
        assert got != "Lead (heavy metal)", text


def test_filling_the_hazard_is_what_made_the_duplicate_visible():
    """The Swiss pair collides on _near_dup_key once Pathogen is filled.

    (source, normalised company, pathogen) returns "" while Pathogen is
    empty, which is why nine reviewer-1 passes argued about scope instead
    of the row being retired as the copy it was.
    """
    from pipeline.merge_master import _near_dup_key
    published = {"Source": "BLV (CH)", "Company": "Barkat Cash & Carry GmbH",
                 "Pathogen": "Lead (heavy metal)"}
    pending = {"Source": "BLV (CH)", "Company": "BARKAT CASH + CARRY GmbH",
               "Pathogen": "Lead (heavy metal)"}
    assert _near_dup_key(published) == _near_dup_key(pending) != ""
    assert _near_dup_key(dict(pending, Pathogen="")) == ""


# ── 2. an insufficient sterilizing value is a hazard both gates can read ─
#
# RappelConso fiches 24515-24518 (MAISON GINISTY, 28/12/2026), Motif "VS
# insuffisante", missed because no list in the repo spoke the phrase.
@pytest.mark.parametrize("text", [
    "VS insuffisante",
    "valeur stérilisatrice insuffisante",
    "Validation insuffisante du traitement thermique (stérilisation) au "
    "regard de la durée de conservation indiquée.",
    "Insufficient validation of the heat treatment (sterilization) for the "
    "stated shelf life",
    "Loss of commercial sterility (insufficient sterilization value)",
])
def test_both_gates_read_an_insufficient_sterilizing_value(text):
    from pipeline._publish_gate import classify_hazard
    from pipeline.gap_finder.rules import classify
    assert classify_hazard(text), text
    assert classify(reason=text).category != "unknown", text


def test_the_published_sterility_label_is_alertable():
    """Every published hazard must be reachable by a subscriber alert."""
    from tools import alert_vocab as av
    for label in (
        "Loss of commercial sterility (insufficient sterilization value)",
        "Loss of commercial sterility (insufficient sterilizing value)",
        "Loss of commercial sterility (potential spoilage, aseptically "
        "packaged)",
    ):
        hits = [k for k, v in av.PATHOGEN.items()
                if any(t in label.lower() for t in v)]
        assert hits, label


# ── 3. a three-digit placeholder reference is stripped ──────────────────
def test_a_three_digit_placeholder_recall_id_is_stripped():
    from pipeline.merge_master import _EMPTY_ID_TEMPLATE
    out = _EMPTY_ID_TEMPLATE.sub(
        " ", "Istamina levels exceeded the regulatory limit (Recall ID 234)")
    assert "234" not in out
    assert out.strip() == "Istamina levels exceeded the regulatory limit"


@pytest.mark.parametrize("text", [
    "Presence of Listeria (Recall ID 842632)",
    "Salmonella (Recall ID FSA-PRIN-47-2026)",
    "E. coli (Recall ID H-0700-2026)",
    "Listeria (Recall ID 287)",            # 3 digits, not a placeholder run
])
def test_a_real_reference_number_survives_the_lower_floor(text):
    from pipeline.merge_master import _EMPTY_ID_TEMPLATE
    assert _EMPTY_ID_TEMPLATE.sub(" ", text).strip() == text


# ── 4. the Italian spelling of histamine, everywhere it is read ─────────
#
# "Istamina" drops the initial H. One token, four tables, swept together.
@pytest.mark.parametrize("text", ["Istamina", "istamina oltre i limiti",
                                  "Istamina exceeding limit", "Histamine"])
def test_istamina_is_histamine_at_every_gate(text):
    from pipeline._publish_gate import classify_hazard
    from pipeline.gap_finder.rules import classify
    from pipeline.enrich_pending_offline import infer_pathogen
    from pipeline.merge_master import names_non_microbial_in_scope_hazard
    assert classify_hazard(text), text
    assert classify(reason=text).category != "unknown", text
    assert infer_pathogen({"Reason": text})[0] == "Histamine", text
    assert names_non_microbial_in_scope_hazard(
        f"The hazard is {text}, not a microbial pathogen"), text


def test_every_copy_of_the_tavily_hazard_table_reads_both_spellings():
    """pipeline/ and review/ ship the same table; both must be swept.

    tools/rebase_and_verify.py carries review/ since 2026-10-27 precisely
    so the two cannot drift again.
    """
    import re
    pat = re.compile(r'\(r"([^"]*istamin[^"]*)"')
    found = 0
    for rel in ("pipeline/gap_finder_tavily.py", "review/gap_finder_tavily.py"):
        text = (ROOT / rel).read_text(encoding="utf-8")
        m = pat.search(text)
        assert m, rel
        assert re.search(m.group(1), "istamina", re.I), (rel, m.group(1))
        assert re.search(m.group(1), "histamine", re.I), (rel, m.group(1))
        found += 1
    assert found == 2


def test_verify_pathogen_in_source_reads_both_spellings():
    import pipeline.verify_pathogen_in_source as vps
    for table in (getattr(vps, n) for n in dir(vps)
                  if isinstance(getattr(vps, n), dict)):
        for key, terms in table.items():
            if "histamin" in str(key).lower():
                assert any("istamin" == t or t.startswith("istamin")
                           for t in terms), (key, terms)


# ── 5. an aggregator headline is refused at the gate, not just reviewer 1 ─
def test_an_aggregator_headline_row_is_refused_by_the_publish_gate():
    """Rule 6h. The row that found it had escalated past reviewer 1."""
    from pipeline._publish_gate import publish_blockers
    row = {
        "Date": "2026-12-21", "Source": "FDA (via Google News)",
        "Company": "Ready Pac Foods, Inc.", "Brand": "Marketside",
        "Product": "Packaged Salad Recalled Over Listeria Risk—Check Your "
                   "Fridge - Martha Stewart",
        "Reason": "Packaged Salad Recalled Over Listeria Risk—Check Your "
                  "Fridge - Martha Stewart",
        "Pathogen": "Listeria monocytogenes", "Class": "Recall",
        "Country": "United States", "Region": "North America",
        "URL": "https://www.fda.gov/safety/recalls-market-withdrawals-"
               "safety-alerts/ready-pac-foods-inc-recalls-four-salad-kits-"
               "due-possible-health-risk-listeria-monocytogenes",
        "Notes": "source_id=GN-3f0bbaeae6ec [via Google News: FDA US food "
                 "recall listeria]",
    }
    blockers = publish_blockers(row)
    assert any("aggregator headline" in b for b in blockers), blockers


def test_filling_the_firm_does_not_release_an_aggregator_headline_row():
    """The confirm agent's hold was 'no recalling firm'. Filling it in was
    the one move that would have published a February-2024 recall."""
    from pipeline._publish_gate import is_publishable
    base = {
        "Date": "2026-12-21", "Source": "FDA (via Google News)",
        "Product": "Salad Recalled Over Listeria Risk - Martha Stewart",
        "Reason": "Salad Recalled Over Listeria Risk - Martha Stewart",
        "Pathogen": "Listeria monocytogenes", "Class": "Recall",
        "Country": "United States", "Region": "North America",
        "URL": "https://www.fda.gov/safety/recalls-market-withdrawals-"
               "safety-alerts/ready-pac-foods-inc-recalls-four-salad-kits",
        "Notes": "[via google news]",
    }
    for firm in ("", "Ready Pac Foods, Inc."):
        assert not is_publishable(dict(base, Company=firm, Brand=firm)), firm


# ── the register itself, after today's repair ───────────────────────────
def test_no_live_row_carries_a_cleanup_stamp(wb):
    import re
    stamp = re.compile(r"\[needs cleanup:")
    bad = [(n, r.get("Date"), str(r.get("Product"))[:50])
           for n in LIVE_SHEETS for r in _rows(wb, n)
           if stamp.search(str(r.get("Notes") or ""))]
    assert not bad, bad


def test_no_published_row_cites_a_host_its_source_does_not_own(wb):
    from pipeline.verify_urls import structural_findings
    bad = [(r["Date"], r["Source"], r["URL"]) for r in _rows(wb, "Recalls")
           if [x for x in structural_findings(r)
               if "does not belong" in x or "landing page" in x]]
    assert not bad, bad


def test_the_four_ginisty_recalls_are_published(wb):
    urls = {str(r.get("URL") or "") for r in _rows(wb, "Recalls")}
    for n in (24515, 24516, 24517, 24518):
        assert any(f"fiche-rappel/{n}/" in u for u in urls), n


def test_no_live_row_carries_the_invented_sardine_reference(wb):
    bad = [(n, r.get("URL")) for n in LIVE_SHEETS for r in _rows(wb, n)
           if "Recall ID 234" in str(r.get("Reason") or "")]
    assert not bad, bad


def test_the_two_archived_pending_rows_left_pending(wb):
    gone = ("ready-pac-foods-inc-recalls-four-salad-kits",
            "recallswiss.admin.ch/customer-access/#Recalls/1225")
    for r in _rows(wb, "Pending"):
        u = str(r.get("URL") or "")
        assert not any(g.lower() in u.lower() for g in gone), u
