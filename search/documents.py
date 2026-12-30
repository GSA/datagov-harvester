import json
import logging
import os
from datetime import date, datetime
from typing import Any

from database.models import Dataset
from harvester.exceptions import EmptyFieldNameException
from search.config import DEFAULT_CATALOG_BASE_URL, INDEX_NAME
from search.formats import format_buckets, is_downloadable
from search.spatial import calc_geometry_centroid
from search.transforms import DcatIndexTransformer, coerce_access_level

logger = logging.getLogger(__name__)


class DatasetDocument:
    DCAT_INDEX_TRANSFORMER = DcatIndexTransformer()

    def __init__(self, dataset: Dataset):
        self.dataset = dataset
        self.INDEX_NAME = INDEX_NAME

    @staticmethod
    def _serialize_dcat_value(value: Any) -> str:
        if isinstance(value, (dict, list)):
            return json.dumps(value, sort_keys=True)
        return str(value)

    @staticmethod
    def _validate_no_empty_keys(obj, path=""):
        if isinstance(obj, dict):
            for key, value in obj.items():
                if key == "":
                    location = path or "root"
                    raise EmptyFieldNameException(
                        f"Field name cannot be an empty string "
                        f"(found at path: {location})"
                    )
                new_path = f"{path}.{key}" if path else key
                DatasetDocument._validate_no_empty_keys(value, new_path)
        elif isinstance(obj, list):
            for index, item in enumerate(obj):
                new_path = f"{path}[{index}]"
                DatasetDocument._validate_no_empty_keys(item, new_path)

    @classmethod
    def _normalize_dcat_metadata_value(cls, value: Any) -> Any:
        cls._validate_no_empty_keys(value)

        if isinstance(value, dict):
            return {
                field: (
                    cls._serialize_dcat_value(field_value)
                    if isinstance(field_value, (dict, list))
                    else field_value
                )
                for field, field_value in value.items()
            }
        if isinstance(value, list):
            return [
                (
                    cls._normalize_dcat_metadata_value(item)
                    if isinstance(item, dict)
                    else (
                        cls._serialize_dcat_value(item)
                        if isinstance(item, list)
                        else item
                    )
                )
                for item in value
            ]
        return value

    @classmethod
    def _normalize_dcat_dates(cls, dcat: dict, dataset_id: Any = None) -> dict:
        """Normalize DCAT values for OpenSearch metadata indexing."""
        normalized_dcat = {key: value for key, value in dcat.items() if key != ""}
        if len(normalized_dcat) != len(dcat):
            logger.warning(
                "Dropping empty-string field name from dcat for dataset %s; "
                "source metadata contains an invalid empty key.",
                dataset_id,
            )
        date_fields = ["modified", "issued"]
        for field in date_fields:
            if field in normalized_dcat:
                value = normalized_dcat[field]
                if isinstance(value, (datetime, date)):
                    normalized_dcat[field] = value.isoformat()
                elif value is not None and not isinstance(value, str):
                    normalized_dcat[field] = str(value)

        # `temporal` is a scalar interval string under DCAT-US v1.1 but a
        # list of PeriodOfTime objects under v3.0; serialize non-string
        # values the same way as `spatial` (json.dumps) instead of str(),
        # which produces an unparseable Python repr for lists/dicts.
        for field in ("spatial", "temporal"):
            value = normalized_dcat.get(field)
            if value is not None and not isinstance(value, str):
                normalized_dcat[field] = cls._serialize_dcat_value(value)

        skip_fields = set(date_fields) | {"publisher", "spatial", "temporal"}
        for field, value in normalized_dcat.items():
            if field in skip_fields:
                cls._validate_no_empty_keys(value, field)
                continue
            normalized_dcat[field] = cls._normalize_dcat_metadata_value(value)
        return normalized_dcat

    def dataset_to_document(self) -> dict:
        """Map a Dataset ORM row into an OpenSearch index document.

        Top-level search fields come from ``DCAT_INDEX_TRANSFORMER``
        (``index_fields``); nested ``dcat`` keeps original DCAT shapes
        (``nested_dcat``), with only date/metadata normalization applied.
        """
        dataset = self.dataset
        # Flat top-level search fields; nested_dcat keeps original DCAT shapes.
        index_fields = self.DCAT_INDEX_TRANSFORMER.transform(dataset.dcat)

        has_spatial = any(
            label.strip().lower() == "geospatial" for label in index_fields["theme"]
        )

        distributions = dataset.dcat.get("distribution")
        if not isinstance(distributions, list):
            distributions = []
        has_download = any(
            isinstance(distribution, dict) and is_downloadable(distribution)
            for distribution in distributions
        )
        nested_dcat = self._normalize_dcat_dates(dataset.dcat, dataset_id=dataset.id)

        index_fields["access_level"] = coerce_access_level(
            dataset.dcat.get("accessLevel") or dataset.dcat.get("accessRights") or None
        )

        spatial_centroid = calc_geometry_centroid(dataset.translated_spatial)
        last_harvested = (
            dataset.last_harvested_date.isoformat()
            if dataset.last_harvested_date
            else None
        )
        organization = dataset.organization.to_dict() if dataset.organization else {}

        popularity = dataset.popularity if dataset.popularity is not None else None

        parent_identifier = getattr(
            getattr(dataset, "harvest_record", None), "parent_identifier", None
        )

        document = {
            "_index": self.INDEX_NAME,
            "_id": dataset.id,
            "title": index_fields["title"],
            "slug": dataset.slug,
            "type": dataset.type,
            "parent_identifier": parent_identifier,
            "last_harvested_date": last_harvested,
            "description": index_fields["description"],
            "publisher": index_fields["publisher"],
            "access_level": index_fields["access_level"],
            "dcat": nested_dcat,
            "keyword": index_fields["keyword"],
            "theme": index_fields["theme"],
            "identifier": index_fields["identifier"],
            "has_spatial": has_spatial,
            "has_download": has_download,
            "distribution_formats": format_buckets(distributions),
            "downloadable_formats": format_buckets(
                distributions, downloadable_only=True
            ),
            "organization": organization,
            "distribution_titles": index_fields["distribution_titles"],
            "popularity": popularity,
            "spatial_shape": dataset.translated_spatial,
            "spatial_centroid": spatial_centroid,
            "harvest_record": self._create_harvest_record_url(dataset),
            "harvest_record_raw": self._create_harvest_record_raw_url(dataset),
        }
        if self._has_harvest_record_transformed(dataset):
            document["harvest_record_transformed"] = (
                self._create_harvest_record_transformed_url(dataset)
            )
        return document

    @staticmethod
    def _catalog_base_url() -> str:
        return os.getenv("CATALOG_BASE_URL", DEFAULT_CATALOG_BASE_URL).rstrip("/")

    @staticmethod
    def _create_harvest_record_url(dataset) -> str | None:
        if not getattr(dataset, "harvest_record_id", None):
            return None
        return (
            f"{DatasetDocument._catalog_base_url()}/harvest_record/"
            f"{dataset.harvest_record_id}"
        )

    @staticmethod
    def _create_harvest_record_raw_url(dataset) -> str | None:
        if not getattr(dataset, "harvest_record_id", None):
            return None
        return (
            f"{DatasetDocument._catalog_base_url()}/harvest_record/"
            f"{dataset.harvest_record_id}/raw"
        )

    @staticmethod
    def _create_harvest_record_transformed_url(dataset) -> str | None:
        if not getattr(dataset, "harvest_record_id", None):
            return None
        return (
            f"{DatasetDocument._catalog_base_url()}/harvest_record/"
            f"{dataset.harvest_record_id}/transformed"
        )

    @staticmethod
    def _has_harvest_record_transformed(dataset) -> bool:
        record = getattr(dataset, "harvest_record", None)
        if record is None:
            return False

        transformed = getattr(record, "source_transform", None)
        if transformed is None:
            return False

        if isinstance(transformed, str) and not transformed.strip():
            return False

        return True
