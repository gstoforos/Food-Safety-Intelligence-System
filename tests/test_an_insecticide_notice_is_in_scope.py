"""lebensmittelwarnung.de 14.12.2026 (Hessen): SCHANI Chilli Powder – Extra
Hot, "Clothianidin und Thiamethoxam", unapproved insecticides. Archived as
"No matching hazard category" because the notice says Insektizide."""
from pipeline._publish_gate import publish_blockers
from pipeline.gap_finder.rules import classify


def test_gap_finder_accepts_insektizide():
    c = classify("Rückruf: Insektizide in SCHANI Chilli Powder – Extra Hot")
    assert c.verdict == "accept"


def test_named_actives_classify():
    assert classify("Clothianidin und Thiamethoxam in Chilipulver").verdict == "accept"


def test_published_row_has_no_blockers():
    row = {"Date": "2026-12-14", "Source": "BVL (DE)", "Company": "Global Foods Trading GmbH",
           "Brand": "SCHANI", "Product": "SCHANI Chilli Powder – Extra Hot, 100 g",
           "Pathogen": "Clothianidin and thiamethoxam (pesticide residue)",
           "Reason": "Residues of clothianidin and thiamethoxam, insecticides not approved in the EU",
           "Class": "Recall", "Country": "Germany", "Outbreak": 0,
           "URL": "https://www.lebensmittelwarnung.de/___lebensmittelwarnung.de/Meldungen/2026/12_Dezember/261214_07_HE_Chillipulver/261214_07_HE_Chilipulver_Meldung.html"}
    assert publish_blockers(row) == []
