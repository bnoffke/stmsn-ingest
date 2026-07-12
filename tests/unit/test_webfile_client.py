from stmsn_ingest.sources.webfiles.client import LinkExtractor, WebFileClient


def test_link_extractor_pulls_hrefs():
    parser = LinkExtractor()
    parser.feed(
        '<html><body><a href="/files/2025taxroll.xlsx">2025</a>'
        '<a name="anchor">no href</a><a href="other.csv">csv</a></body></html>'
    )
    assert parser.links == ["/files/2025taxroll.xlsx", "other.csv"]


def test_case_variations_order_and_dedup():
    client = WebFileClient()
    variations = client._generate_case_variations("2025taxroll.xlsx")
    assert variations[0] == "2025taxroll.xlsx"  # original always first
    assert "2025TAXROLL.XLSX" in variations
    assert "2025TaxRoll.xlsx" in variations  # midpoint PascalCase split
    assert len(variations) == len(set(variations))


def test_extract_partition_values():
    client = WebFileClient()
    values = client._extract_partition_values(
        "2025taxroll.xlsx", [{"field": "year", "source": "filename", "pattern": r"\d{4}"}]
    )
    assert values == {"year": "2025"}


def test_extract_partition_values_no_match():
    client = WebFileClient()
    assert (
        client._extract_partition_values(
            "taxroll.xlsx", [{"field": "year", "pattern": r"\d{4}"}]
        )
        == {}
    )
