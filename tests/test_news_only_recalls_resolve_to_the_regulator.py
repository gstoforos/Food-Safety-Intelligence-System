"""A recall reported by the news must resolve to the regulator's own notice.

2026-12-08. In one week the news gap finder discarded, as "no-authority-url
... (news-only discovery)", four real recalls whose regulator notices existed:
EFET 5433 WOWCHI MOCHI (metal), and three lebensmittelwarnung.de Meldungen —
Woelke Pfefferbeisser (Listeria), Orto Mio olive oil (glass), Jeden Tag
cheddar (metal). Germany had no index for the Tier-2 resolver at all; Greece's
resolver read only the headline, missed two terse ones and matched a third to
an older, different recall. These tests use the real headlines and the real
index rows.
"""
from unittest import mock

import pipeline.gap_finder.article_fetcher as af
from pipeline.gap_finder.authority_url_finder import resolve_authority_url_via_search
from pipeline.gap_finder.countries.de import GERMANY
from pipeline.gap_finder.countries.gr import GREECE

EFET = "https://www.efet.gr/index.php/el/enimerosi/deltia-typou/anakleiseis-cat/item/"
EFET_INDEX = (
    f'<a href="{EFET}5433-deltio-typou-anaklisi-proiontos-mochi-salted-caramel">'
    'Δελτίο Τύπου: Ανάκληση προϊόντος MOCHI SALTED CARAMEL</a>'
    f'<a href="{EFET}5425-deltio-typou-anaklisi-epidorpion-me-vasi-to-gala-arla-protein-pudding">'
    'ΔΕΛΤΙΟ ΤΥΠΟΥ: Ανάκληση Επιδορπίων με βάση το γάλα "ARLA PROTEIN PUDDING"</a>'
)
MOCHI = EFET + "5433-deltio-typou-anaklisi-proiontos-mochi-salted-caramel"
MOCHI_BODY = ("Ο ΕΦΕΤ ανακοινώνει την ανάκληση του προϊόντος «WOWCHI MOCHI SALTED "
              "CARAMEL» της εταιρείας SWEET MAM λόγω πιθανής παρουσίας μεταλλικού "
              "ξένου σώματος.")

LMW = "https://www.lebensmittelwarnung.de/___lebensmittelwarnung.de/Meldungen/2026/"
LMW_INDEX = (
    f'<a href="{LMW}12_Dezember/261204_03_BW_Irischer_Cheddar_gerieben_200_Gramm/'
    '261204_03_BW_Irischer_Cheddar_gerieben_200_Gramm.html">Irischer Cheddar gerieben 200 Gramm</a>'
    f'<a href="{LMW}12_Dezember/261204_02_NI_Natives_Oliven%C3%B6l_extra_Orto_Mio/'
    '261204_02_NI_Natives_Oliven%C3%B6l_extra_Orto_Mio.html">Natives Olivenöl extra Orto Mio</a>'
    f'<a href="{LMW}12_Dezember/261203_01_SH_Pfefferbeisser/261203_01_SH_Pfefferbeisser_Meldung.html">'
    'Pfefferbeisser 50 und 250 Gramm</a>'
    f'<a href="{LMW}11_November/261127_33_BY_Soba/261127_33_BY_Soba.html">Hakubaku Soba (Bio) 270 Gramm</a>'
)


def _resolve(title, cfg, index, body=""):
    with mock.patch.object(af, "fetch_html", return_value=(cfg.authority_index_url, index, "ok")):
        return resolve_authority_url_via_search(title, cfg, body=body)


def test_germany_has_an_index_for_the_resolver():
    assert GERMANY.authority_index_url == "https://www.lebensmittelwarnung.de/"


def test_the_german_headlines_resolve_to_their_meldung():
    cases = {
        "Rückruf: Fremdkörper aus Metall in „Jeden Tag“ geriebenem Irischen Cheddar":
            "Irischer_Cheddar",
        "Rückruf: Glasfremdkörper in orto mio natives Olivenöl extra": "Orto_Mio",
        "Listerien: Woelke ruft Pfefferbeisser zurück": "Pfefferbeisser",
    }
    for title, want in cases.items():
        assert want in _resolve(title, GERMANY, LMW_INDEX), title


def test_every_mochi_headline_resolves_to_efet_5433_once_the_body_is_read():
    for title in (
        "ΕΦΕΤ: Ανάκληση προϊόντος «WOWCHI MOCHI SALTED CARAMEL» - Skai.gr",
        "Ανακαλούνται παγωτά mochi από τον ΕΦΕΤ λόγω πιθανής παρουσίας μεταλλικού ξένου σώματος - ProtoThema",
        "ΕΦΕΤ: Ανάκληση παρτίδων mochi λόγω μεταλλικού ξένου σώματος - News 24/7",
        "ΕΦΕΤ: Ανακαλείται παγωμένο επιδόρπιο λόγω πιθανής παρουσίας μεταλλικού σώματος - Kathimerini",
    ):
        assert _resolve(title, GREECE, EFET_INDEX, body=MOCHI_BODY) == MOCHI, title


def test_one_shared_generic_word_no_longer_picks_an_older_recall():
    # The Kathimerini headline's only overlap with ARLA 5425 is "επιδόρπιο".
    # With the body read and the mochi item absent, nothing must match.
    only_arla = EFET_INDEX.split("</a>", 1)[1]
    got = _resolve("ΕΦΕΤ: Ανακαλείται παγωμένο επιδόρπιο λόγω πιθανής παρουσίας "
                   "μεταλλικού σώματος - Kathimerini", GREECE, only_arla,
                   body=MOCHI_BODY)
    assert got == ""


def test_without_a_body_the_terse_title_rule_is_unchanged():
    assert _resolve("ΕΦΕΤ: Ανάκληση προϊόντος «WOWCHI MOCHI SALTED CARAMEL» - Skai.gr",
                    GREECE, EFET_INDEX) == MOCHI


# ── 2026-12-09: the same fix for five more countries ────────────────────────
# Each index row below is copied from the authority's own listing as read on
# 2026-12-09; each headline is a plausible news headline for that recall.
import importlib

import pytest


def _cfg(module, name):
    return getattr(importlib.import_module(f"pipeline.gap_finder.countries.{module}"), name)


CASES = [
    ("ch", "SWITZERLAND",
     '<a href="https://www.blv.admin.ch/de/newnsb/XOtInOpS75hr">Mehr über «Öffentliche Warnung: '
     'Listerien in Rauchlachsprodukten, verkauft bei Manor»</a>'
     '<a href="https://www.blv.admin.ch/de/newnsb/w8IzNCEFCNyP">Mehr über «Öffentliche Warnung: '
     'Chlorpyrifos in Toor Dal der Marke TRS»</a>',
     "Listerien: Manor ruft Rauchlachs zurück", "XOtInOpS75hr"),
    ("fi", "FINLAND",
     '<a href="https://www.ruokavirasto.fi/elintarvikkeet/ohjeita-kuluttajille/takaisinvedot-2023-/'
     'pakastetussa-chilissa-kadmiumylitys/">Pakastetussa chilissä kadmiumylitys</a>'
     '<a href="https://www.ruokavirasto.fi/elintarvikkeet/ohjeita-kuluttajille/takaisinvedot-2023-/'
     'valipalapatukoissa-metalliriski/">Välipalapatukoissa metalliriski</a>',
     "Ruokavirasto: pakastetussa chilissä liikaa kadmiumia", "kadmiumylitys"),
    ("no", "NORWAY",
     '<a href="https://www.mattilsynet.no/tilbakekallinger/strandamor-kveil-los-vekt-ca-7-5-kg-'
     'tilbakekalles-pa-grunn-av-mugg">Strandamør kveil, løs vekt ca 7,5 kg, tilbakekalles på grunn av mugg</a>'
     '<a href="https://www.mattilsynet.no/tilbakekallinger/sunkost-superfood-kakaopulver-tilbakekalles">'
     'Sunkost Superfood Kakaopulver tilbakekalles</a>',
     "Strandamør kveil tilbakekalles etter funn av mugg", "strandamor-kveil"),
    ("nl", "NETHERLANDS",
     '<a href="https://www.nvwa.nl/actueel/nieuws/2026/12/07/veiligheidswaarschuwing-lidl-schoencadeautjes">'
     'Veiligheidswaarschuwing Lidl Schoencadeautjes 7 december 2026</a>'
     '<a href="https://www.nvwa.nl/actueel/nieuws/2026/12/07/veiligheidswaarschuwing-handson-telescoopladder-11-treden">'
     'Veiligheidswaarschuwing Handson telescoopladder 11 treden</a>',
     "Lidl roept schoencadeautjes terug", "lidl-schoencadeautjes"),
    ("iceland", "ICELAND",
     '<a href="https://www.mast.is/is/um-mast/frettir/frettir/adskotahlutur-i-orkustykki">'
     'Aðskotahlutur í orkustykki</a>'
     '<a href="https://www.mast.is/is/um-mast/frettir/frettir/utgafa-a-breyttu-leyfi-arnarlax-ehf-laxabraut-thorlakshofn">'
     'Útgáfa á breyttu leyfi Arnarlax ehf., Laxabraut, Þorlákshöfn.</a>',
     "MAST: aðskotahlutur fannst í orkustykki", "adskotahlutur-i-orkustykki"),
]


@pytest.mark.parametrize("module,name,index,title,want", CASES, ids=[c[0] for c in CASES])
def test_more_countries_resolve_a_news_headline_to_the_notice(module, name, index, title, want):
    cfg = _cfg(module, name)
    assert cfg.authority_index_url, module
    assert want in _resolve(title, cfg, index), (module, title)


# ── 2026-12-10: Denmark, whose recall list is only readable as RSS ──────────
DK_RSS = """<?xml version="1.0"?><rss><channel>
<item><title>Tilbagekald: Risiko for biller i grødris</title>
<link>https://www.foedevarestyrelsen.dk/nyheder/tilbagekaldte-produkter/2026/dec/biller-i-groedris</link>
<pubDate>Wed, 09 Dec 2026 10:52:06 GMT</pubDate></item>
<item><title>Tilbagekald - Risiko for mykotoksiner i frikadellemix</title>
<link>https://www.foedevarestyrelsen.dk/nyheder/tilbagekaldte-produkter/2026/dec/tilbagekald-risiko-for-mykotoksiner-i-frikadellemix</link>
<pubDate>Tue, 01 Dec 2026 10:12:45 GMT</pubDate></item>
</channel></rss>"""


def test_denmark_reads_its_rss_index_and_finds_the_pama_notice():
    import pipeline.gap_finder.countries.dk as m
    dk = next(v for v in vars(m).values() if type(v).__name__ == "CountryConfig")
    assert "DynamicRss" in dk.authority_index_url
    got = _resolve("Tilbagekalder grødris: Der kan være biller i Pama grødris", dk, DK_RSS)
    assert got.endswith("/2026/dec/biller-i-groedris")
