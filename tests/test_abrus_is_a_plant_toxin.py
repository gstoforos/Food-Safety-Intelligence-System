"""AESAN alerta 2026_90 (ES2026/747, 2026-12-16): duck pâté and foie fondant
with Abrus precatorius seeds (abrin). The Spanish gap finder archived it as
"No matching hazard category" because no hazard list knew the plant. Every
gate must now see it as a natural (plant) toxin.
"""
from pipeline._publish_gate import publish_blockers
from pipeline.gap_finder import rules

PATHOGEN = "Abrin (Abrus precatorius seeds)"
SPANISH = ("Alerta por presencia de semillas de Abrus precatorius en paté "
           "procedente de España (Ref. ES2026/747)")


def test_gap_finder_knows_abrus():
    text = SPANISH.lower()
    lists = [v for v in vars(rules).values() if isinstance(v, (set, frozenset))]
    assert any(any(n in text for n in lst if isinstance(n, str)) for lst in lists)


def test_published_abrin_row_reaches_an_alert():
    row = {"Date": "2026-12-16", "Source": "AESAN (ES)",
           "Company": "Producer not named on the notice", "Brand": "Mitjans",
           "Product": "Duck pâté with four peppers", "Pathogen": PATHOGEN,
           "Reason": "Presence of highly toxic Abrus precatorius seeds",
           "Class": "Alert", "Country": "Spain", "Outbreak": 0,
           "URL": "https://www.aesan.gob.es/alertas/2026_90"}
    assert publish_blockers(row) == []


def test_enrich_schema_files_abrin_as_biotoxin():
    from pipeline import enrich_schema
    src = open(enrich_schema.__file__, encoding="utf-8").read()
    assert '("abrin", "biotoxin")' in src
