"""Repair 2026-12-31 (b): the moringa Salmonella Newport outbreak counts once."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _rows():
    d = json.loads((ROOT / "docs" / "data" / "recalls.json").read_text(encoding="utf-8"))
    return d if isinstance(d, list) else d.get("recalls", d.get("rows", []))


def test_the_two_fda_moringa_rows_are_one_outbreak_event():
    from pipeline._outbreak_id import derive
    hits = [r for r in _rows() if "moringa" in str(r.get("Product", "")).lower()
            and str(r.get("Source")) == "FDA" and str(r.get("Outbreak")) == "1"
            and str(r.get("Date", "")).startswith("2026-0")
            and ("Ambrosia" in str(r.get("Company")) or "Art Monkey" in str(r.get("Company")))]
    if not hits:
        return
    ids = {derive(r)[0] for r in hits}
    assert ids == {"fda:salmonella-newport-moringa-2026"}, ids


def test_ambrosia_represents_the_event_and_art_monkey_steps_aside():
    from pipeline._outbreak_id import dedupe_outbreak_flags
    pair = [{"Outbreak": 1, "Source": "FDA", "Date": "2026-01-28", "Company": "Art Monkey",
             "URL": "https://www.fda.gov/x/why-not", "Notes": "[outbreak:fda:m]"},
            {"Outbreak": 1, "Source": "FDA", "Date": "2026-02-13", "Company": "Ambrosia",
             "URL": "https://www.fda.gov/x/ambrosia", "Notes": "[outbreak:fda:m] [outbreak-keeper]"}]
    losers = dedupe_outbreak_flags(pair)
    assert [r["Company"] for r in losers] == ["Art Monkey"]
