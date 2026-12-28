from search.mappings import MAPPINGS


def test_has_download_field_mapping():
    assert MAPPINGS["properties"]["has_download"]["type"] == "boolean"


def test_access_level_field_mapping():
    assert MAPPINGS["properties"]["access_level"]["type"] == "keyword"


def test_format_field_mappings():
    assert MAPPINGS["properties"]["distribution_formats"] == {"type": "keyword"}
    assert MAPPINGS["properties"]["downloadable_formats"] == {"type": "keyword"}
