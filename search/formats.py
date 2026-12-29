from __future__ import annotations

from pathlib import PurePosixPath
from typing import Any
from urllib.parse import urlparse

WEB_PAGE = "Web page"
UNKNOWN = "Unknown"
OTHER = "Other"

FORMAT_BUCKETS = (
    "CSV",
    "JSON",
    "XML",
    "Excel",
    "PDF",
    "ZIP",
    "TIFF",
    "Shapefile",
    "NetCDF",
    "KML",
    "GeoJSON",
    "Images",
    "Text",
    "API",
    OTHER,
    UNKNOWN,
)

_UNINFORMATIVE_TOKENS = {
    "application/octet-stream",
    "placeholder/value",
    "octet-stream",
    "binary",
    "bin",
}

_TOKEN_BUCKETS = {
    "text/csv": "CSV",
    "csv": "CSV",
    "application/json": "JSON",
    "json": "JSON",
    "application/xml": "XML",
    "text/xml": "XML",
    "xml": "XML",
    "application/vnd.ms-excel": "Excel",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "Excel",
    "xls": "Excel",
    "xlsx": "Excel",
    "excel": "Excel",
    "application/pdf": "PDF",
    "pdf": "PDF",
    "application/zip": "ZIP",
    "application/x-zip-compressed": "ZIP",
    "application/gzip": "ZIP",
    "zip": "ZIP",
    "gz": "ZIP",
    "image/tiff": "TIFF",
    "tif": "TIFF",
    "tiff": "TIFF",
    "geotiff": "TIFF",
    "shp": "Shapefile",
    "shapefile": "Shapefile",
    "application/x-netcdf": "NetCDF",
    "nc": "NetCDF",
    "netcdf": "NetCDF",
    "application/vnd.google-earth.kml+xml": "KML",
    "application/vnd.google-earth.kmz": "KML",
    "kml": "KML",
    "kmz": "KML",
    "application/geo+json": "GeoJSON",
    "geojson": "GeoJSON",
    "image/png": "Images",
    "image/jpeg": "Images",
    "image/gif": "Images",
    "png": "Images",
    "jpg": "Images",
    "jpeg": "Images",
    "gif": "Images",
    "text/plain": "Text",
    "txt": "Text",
    "api": "API",
    "text/html": WEB_PAGE,
    "html": WEB_PAGE,
    "htm": WEB_PAGE,
}

_SUBSTRING_BUCKETS = (
    ("shapefile", "Shapefile"),
    ("geotiff", "TIFF"),
    ("netcdf", "NetCDF"),
    ("geojson", "GeoJSON"),
    ("csv", "CSV"),
    ("excel", "Excel"),
)


def _clean(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    return value.strip().lower()


def _recognized_bucket(token: str) -> str | None:
    if not token or token in _UNINFORMATIVE_TOKENS:
        return None
    bucket = _TOKEN_BUCKETS.get(token)
    if bucket:
        return bucket
    for needle, substring_bucket in _SUBSTRING_BUCKETS:
        if needle in token:
            return substring_bucket
    return None


def _url_extension(distribution: dict) -> str:
    url = _clean(distribution.get("downloadURL")) or _clean(
        distribution.get("accessURL")
    )
    extension = PurePosixPath(urlparse(url).path).suffix.lstrip(".")
    return extension if extension in _TOKEN_BUCKETS else ""


def classify_distribution(distribution: dict) -> str:
    declared = (
        _clean(distribution.get("mediaType")),
        _clean(distribution.get("format")),
    )
    for token in (*declared, _url_extension(distribution)):
        bucket = _recognized_bucket(token)
        if bucket is not None:
            return bucket
    if any(token and token not in _UNINFORMATIVE_TOKENS for token in declared):
        return OTHER
    return UNKNOWN


def is_downloadable(distribution: dict) -> bool:
    return bool(_clean(distribution.get("downloadURL"))) and (
        classify_distribution(distribution) != WEB_PAGE
    )


def format_buckets(distributions: Any, *, downloadable_only: bool = False) -> list[str]:
    if not isinstance(distributions, list):
        return []
    buckets = set()
    for distribution in distributions:
        if not isinstance(distribution, dict):
            continue
        if downloadable_only and not is_downloadable(distribution):
            continue
        bucket = classify_distribution(distribution)
        if bucket != WEB_PAGE:
            buckets.add(bucket)
    return sorted(buckets)
