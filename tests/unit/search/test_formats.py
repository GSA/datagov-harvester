import pytest

from search.formats import (
    UNKNOWN,
    WEB_PAGE,
    classify_distribution,
    format_buckets,
    is_downloadable,
)


@pytest.mark.parametrize(
    "distribution, expected",
    [
        ({"mediaType": "text/csv"}, "CSV"),
        ({"format": "csv"}, "CSV"),
        ({"format": "CSV"}, "CSV"),
        ({"downloadURL": "https://example.gov/data.csv"}, "CSV"),
        ({"downloadURL": "https://example.gov/data.csv?x=1"}, "CSV"),
        ({"mediaType": "application/zip", "format": "CSV"}, "ZIP"),
        ({"mediaType": "text/html", "format": "CSV"}, WEB_PAGE),
        ({"mediaType": "application/octet-stream", "format": "CSV"}, "CSV"),
        (
            {"mediaType": "placeholder/value", "downloadURL": "https://e.gov/a.json"},
            "JSON",
        ),
        ({"mediaType": "application/octet-stream"}, UNKNOWN),
        ({"mediaType": "placeholder/value"}, UNKNOWN),
        ({"mediaType": "application/vnd.google-earth.kml+xml"}, "KML"),
        ({"format": "Shapefile Zip File"}, "Shapefile"),
        ({"mediaType": "application/x-custom"}, "Other"),
        ({"mediaType": "application/vnd.geo+json", "format": "GeoJSON"}, "GeoJSON"),
        ({"mediaType": "application/ld+json", "format": "JSON"}, "JSON"),
        (
            {
                "mediaType": "application/x-gzip",
                "downloadURL": "https://e.gov/a.csv.gz",
            },
            "ZIP",
        ),
        ({"mediaType": "application/x-custom", "format": "Custom"}, "Other"),
        ({"downloadURL": "https://e.gov/download.aspx?id=3"}, UNKNOWN),
        ({"downloadURL": "https://e.gov/index.php"}, UNKNOWN),
        ({"downloadURL": "https://e.gov/datasets/v1.0"}, UNKNOWN),
        ({"downloadURL": "https://e.gov/file.csvx"}, UNKNOWN),
        (
            {
                "mediaType": "application/x-custom",
                "downloadURL": "https://e.gov/index.php",
            },
            "Other",
        ),
        ({}, UNKNOWN),
    ],
)
def test_classify_distribution(distribution, expected):
    assert classify_distribution(distribution) == expected


def test_is_downloadable_requires_download_url():
    assert not is_downloadable(
        {"mediaType": "text/csv", "accessURL": "https://e.gov/x"}
    )
    assert not is_downloadable({"mediaType": "text/csv", "downloadURL": "  "})


def test_is_downloadable_excludes_web_pages():
    assert not is_downloadable(
        {"mediaType": "text/html", "downloadURL": "https://e.gov/page"}
    )


@pytest.mark.parametrize(
    "media_type", ["application/octet-stream", "placeholder/value"]
)
def test_is_downloadable_keeps_unknown_types(media_type):
    assert is_downloadable(
        {"mediaType": media_type, "downloadURL": "https://e.gov/file"}
    )


def test_format_buckets_unique_sorted_without_web_pages():
    distributions = [
        {"mediaType": "text/csv", "downloadURL": "https://e.gov/a.csv"},
        {"mediaType": "text/csv"},
        {"mediaType": "text/html", "downloadURL": "https://e.gov/page"},
        "not-a-dict",
        {"mediaType": "application/json"},
    ]

    assert format_buckets(distributions) == ["CSV", "JSON"]
    assert format_buckets(distributions, downloadable_only=True) == ["CSV"]


@pytest.mark.parametrize("value", [None, "text", 5])
def test_format_buckets_ignores_non_list(value):
    assert format_buckets(value) == []
