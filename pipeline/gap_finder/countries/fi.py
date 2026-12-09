"""
AFTS Food Safety Intelligence — Gap Finder
Country config: Finland (Ruokavirasto — Finnish Food Authority)

Finnish food-recall regime:
  - Ruokavirasto (formerly Evira) at ruokavirasto.fi publishes alerts
    ("takaisinvedot" / recalls).
  - Finnish is Finno-Ugric (Uralic family) — completely separate vocabulary
    from Indo-European languages. Compound words common.
  - Volume: ~30-50 recalls/year (small market).
  - Vocabulary:
      "takaisinveto"    = recall (noun)
      "vetää takaisin"  = recalls (verb)
      "varoitus"        = warning
      "elintarvike"     = food
      "älä syö"         = do not eat
      "allergeeni"      = allergen

Note: workflow runs at 21:00 Stockholm = 22:00 Helsinki. Acceptable for
daily aggregation; Finnish news sources are stable through evening.
"""

from .base import CountryConfig, RssSource, register


FINLAND = CountryConfig(
    code="fi",
    name_en="Finland",
    name_local="Suomi",

    authority_short="Ruokavirasto",
    authority_full="Ruokavirasto (Finnish Food Authority)",
    authority_domain="ruokavirasto.fi",
    # 2026-12-09. Index for the Tier-2 resolver: Ruokavirasto's consumer recall list — newest first, each linking its own takaisinvedot-2023-/<slug>/ page titled with product and hazard ("Pakastetussa chilissä kadmiumylitys").
    # Without one, every recall the news reported without hyperlinking the
    # notice was rejected as "news-only" (see Germany, 2026-12-08).
    authority_index_url="https://www.ruokavirasto.fi/henkiloasiakkaat/tietoa-elintarvikkeista/takaisinvedot/",
    # REWRITTEN 2026-12-09 (morning fix pass) against the Ruokavirasto URLs
    # already in the register. It read
    #
    #     r"(takaisinveto|varoitus|tiedote|uutiset)"
    #
    # and Ruokavirasto publishes every per-recall page under the PLURAL
    # index segment "takaisinvedot-2023-":
    #
    #     /elintarvikkeet/ohjeita-kuluttajille/takaisinvedot-2023-/<slug>/
    #
    # "takaisinvedot" does not contain "takaisinveto" — Finnish inflects the
    # stem, takaisinvedo-t against takaisinvet-o — so the item regex refused
    # the authority's OWN recall page. Every such URL whose slug did not
    # happen to repeat the singular word was rejected at the authority-URL
    # gate as "no-authority-url: … (news-only discovery)" while the official
    # Ruokavirasto URL sat in the row's own URL column.
    #
    # MEASURED on 2026-12-09: two rows in Weekly_Rejected, both with a
    # ruokavirasto.fi/takaisinvedot-2023-/ URL on them —
    #   * 03.12.2026 "Hyväksymätöntä uuselintarviketta ravintolisissä"
    #     (THERA Nordic Oy, zinc carnosine, an unapproved novel food),
    #     rejected 05.12 and never published anywhere;
    #   * 25.11.2026 "K-Supermarket Tapiolan kalapihveissä nitriittisuolaa",
    #     re-rejected 09.12 although the daily-global review had already
    #     published the same recall from the same URL on 26.11 — which is
    #     what tests/test_a_recall_is_not_both_published_and_rejected.py
    #     reported this morning.
    # Of the four Ruokavirasto rows in Recalls, only two are reachable by the
    # old regex, and both only because their slug repeats "takaisinveto".
    #
    # The first alternative requires a SLUG after the index segment, so the
    # bare listing .../takaisinvedot-2023-/ still does not match (fi has no
    # authority_index_url, so url_is_index cannot refuse it for us).
    authority_item_url_regex=(
        r"(takaisinvedot[^/]*/[^/]+"
        r"|takaisinveto|varoitus|tiedote|uutiset)"
    ),

    rss_sources=[
        # Major Finnish news outlets
        RssSource("yle.fi", [
            "https://feeds.yle.fi/uutiset/v1/majorHeadlines/YLE_UUTISET.rss",
            "https://feeds.yle.fi/uutiset/v1/recent.rss?publisherIds=YLE_UUTISET",
        ]),
        RssSource("hs.fi", [
            "https://www.hs.fi/rss/tuoreimmat.xml",
        ]),
        RssSource("iltalehti.fi", [
            "https://www.iltalehti.fi/rss/uutiset.xml",
        ]),
        RssSource("is.fi", [
            "https://www.is.fi/rss/tuoreimmat.xml",
        ]),
        RssSource("mtvuutiset.fi", [
            "https://www.mtvuutiset.fi/api/feed/rss/uutiset_uusimmat",
        ]),
        RssSource("maaseuduntulevaisuus.fi", [
            "https://www.maaseuduntulevaisuus.fi/rss",
        ]),
    ],
    google_news_domains=[
        "ruokavirasto.fi",
        "yle.fi", "hs.fi", "iltalehti.fi", "is.fi", "mtvuutiset.fi",
        "kauppalehti.fi", "talouselama.fi", "maaseuduntulevaisuus.fi",
    ],
    google_news_keywords=[
        "Ruokavirasto takaisinveto",
        "elintarvike takaisinveto",
        "takaisinveto salmonella",
        "takaisinveto listeria",
        "elintarvikevaroitus",
        '"Lidl" takaisinveto Suomi',
        '"K-ruoka" takaisinveto',
        '"S-ryhmä" takaisinveto',
    ],

    bulk_index_queries=[
        "site:ruokavirasto.fi takaisinveto 2026",
        "site:ruokavirasto.fi Salmonella OR Listeria",
        "site:ruokavirasto.fi varoitus elintarvike",
    ],

    language_name="Finnish",
    language_code="fi",
    brand_handling_note=(
        "Finnish brands often use diacritics (ä, ö). Preserve original "
        "casing. Examples: 'K-ruoka', 'S-ryhmä', 'Prisma', 'Lidl Suomi', "
        "'Alepa', 'K-Citymarket', 'Valio', 'HKScan', 'Atria', 'Fazer'."
    ),

    recall_signal_terms=[
        "takaisinveto", "takaisinvedot", "takaisinvedetään",
        "vetää takaisin", "vetävät takaisin", "vedetty takaisin",
        "elintarvikevaroitus", "ruokavaroitus",
        "varoitus elintarvike",
        "älä syö", "ala syo", "ei saa syödä",
        "ruokavirasto",
        "salmonella", "listeria", "listeria monocytogenes",
        "ei ilmoitettu", "ilmoittamaton",
    ],

    timezone="Europe/Helsinki",
    run_local_hour=21,
    # Helsinki: EEST=UTC+3 (summer), EET=UTC+2 (winter)
    # But workflow runs at 21:00 Stockholm = 22:00 Helsinki
    # We still gate by Stockholm in the YAML, so these offsets are advisory
    cron_utc_offsets=(18, 19),
)


register(FINLAND)
