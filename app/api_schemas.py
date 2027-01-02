from enum import Enum as PyEnum

import marshmallow
from apiflask import Schema, validators
from apiflask.fields import (
    UUID,
    Boolean,
    DateTime,
    Dict,
    Enum,
    Integer,
    List,
    Raw,
    String,
)
from marshmallow import ValidationError, validate

from app.constants import (
    JOB_TYPE_VALUES,
    ORGANIZATION_SLUG_MAX_LENGTH,
    SLUG_ERROR_MESSAGE,
    SLUG_OPENAPI_PATTERN,
    SLUG_REGEX,
)
from shared.constants import (
    ACTION_VALUES,
    FREQUENCY_VALUES,
    JOB_STATUS_VALUES,
    NOTIFICATION_FREQUENCY_VALUES,
    ORGANIZATION_TYPE_VALUES,
    RECORD_STATUS_VALUES,
    SCHEMA_TYPE_VALUES,
    SEVERITY_VALUES,
    SOURCE_TYPE_VALUES,
)


def _to_enum(name, values):
    """Make an iterable of values into a Python enum.

    The produced enum has the name and values the same.
    """
    return PyEnum(name, [(a, a) for a in values])


ACTION_ENUM = _to_enum("Action", ACTION_VALUES)
FREQUENCY_ENUM = _to_enum("Frequency", FREQUENCY_VALUES)
JOB_STATUS_ENUM = _to_enum("JobStatus", JOB_STATUS_VALUES)
NOTIFICATION_FREQUENCY_ENUM = _to_enum(
    "NotificationFrequency", NOTIFICATION_FREQUENCY_VALUES
)
ORGANIZATION_TYPE_ENUM = _to_enum("OrganizationType", ORGANIZATION_TYPE_VALUES)
RECORD_STATUS_ENUM = _to_enum("RecordStatus", RECORD_STATUS_VALUES)
SCHEMA_TYPE_ENUM = _to_enum("SchemaType", SCHEMA_TYPE_VALUES)
SEVERITY_ENUM = _to_enum("Severity", SEVERITY_VALUES)
SOURCE_TYPE_ENUM = _to_enum("SourceType", SOURCE_TYPE_VALUES)


# must be created from a dict because "type" key
ErrorInfo = Schema.from_dict(
    {
        "id": UUID(required=True),
        "date_created": DateTime(),
        "type": String(),
        "message": String(),
        "severity": Enum(SEVERITY_ENUM),
        "harvest_record_id": UUID(required=True),
        "harvest_job_id": UUID(allow_none=True),
    },
    name="ErrorInfo",
)


class JobInfo(Schema):
    id = UUID(required=True)
    harvest_source_id = UUID(required=True)
    status = Enum(JOB_STATUS_ENUM, required=True)
    job_type = String()
    date_created = DateTime()
    date_started = DateTime()
    date_finished = DateTime()
    records_total = Integer()
    records_added = Integer()
    records_updated = Integer()
    records_deleted = Integer()
    records_errored = Integer()
    records_ignored = Integer()
    records_validated = Integer()
    records_warned = Integer()


class JobCreate(Schema):
    id = String()
    harvest_source_id = String(required=True)
    status = String(required=True, validate=validate.OneOf(JOB_STATUS_VALUES))
    job_type = String(validate=validate.OneOf(JOB_TYPE_VALUES))
    date_created = DateTime()
    date_started = DateTime()
    date_finished = DateTime()
    records_total = Integer()
    records_added = Integer()
    records_updated = Integer()
    records_deleted = Integer()
    records_errored = Integer()
    records_warned = Integer()
    records_ignored = Integer()
    records_validated = Integer()
    dcatus_catalog = Raw()


class OrgCreate(Schema):
    id = UUID()
    name = String(required=True)
    logo = String()
    description = String()
    slug = String(
        required=True,
        validate=[
            validators.Length(max=ORGANIZATION_SLUG_MAX_LENGTH),
            validators.Regexp(SLUG_REGEX, error=SLUG_ERROR_MESSAGE),
        ],
        # apispec would publish SLUG_REGEX, which JavaScript can't read
        metadata={"pattern": SLUG_OPENAPI_PATTERN},
    )
    organization_type = Enum(ORGANIZATION_TYPE_ENUM, required=True)
    aliases = List(String())
    code_repo_url = String()
    code_repo_exempt = Boolean()

    @marshmallow.validates("code_repo_url")
    def validate_code_repo_url(self, value, **kwargs):
        """Validate that code_repo_url starts with http:// or https://."""
        if value and value.strip():
            if not (value.startswith("http://") or value.startswith("https://")):
                raise ValidationError("URL must start with http:// or https://")

    @marshmallow.post_load
    def unwrap_organization_type(self, data, **kwargs):
        """Return the organization type as the plain string.

        The Enum field deserializes to the enum member, but
        Organization.organization_type is declared with the values
        themselves, so the member reaches the insert as
        "OrganizationType.Non-Profit" and Postgres rejects it. _to_enum
        builds these with the name and the value the same, so the value is
        exactly what came in.
        """
        organization_type = data.get("organization_type")
        if isinstance(organization_type, PyEnum):
            data["organization_type"] = organization_type.value
        return data


class OrgUpdate(OrgCreate):
    """Input for the organization edit API.

    Derived from OrgCreate so edit and create share the same field rules
    (slug pattern and length, URL protocol, organization type, ...). Every
    field is optional because an edit is a partial update, but a field that
    is present must still pass the create rules, so an empty slug is still
    rejected. The id can't be edited, so it is excluded and, like any other
    unknown field, rejected. code_repo_url also accepts null, which clears
    it, as this endpoint has always allowed.
    """

    class Meta:
        exclude = ("id",)

    code_repo_url = String(allow_none=True)

    def __init__(self, *args, **kwargs):
        kwargs.setdefault("partial", True)
        super().__init__(*args, **kwargs)


class OrgInfo(OrgCreate):
    id = UUID(required=True)
    source_count = Integer()


class RecordIssueQuery(Schema):
    """Query input for the per-record issue route.

    Query schemas are inlined as OpenAPI `parameters` rather than added to
    `components.schemas`, so this documents the filter without adding a
    schema definition.
    """

    severity = Enum(SEVERITY_ENUM)


class BaseQueryInfo(Schema):
    """Base query parameters available to all collection endpoints."""

    facets = String()
    harvest_job_id = UUID()
    harvest_source_id = UUID()
    facets = String(
        metadata={
            "description": (
                "Advanced filtering using facet syntax. "
                "Format: 'field operator value' where operator is one of: "
                "eq, ne, gt, ge, lt, le, like_op, notlike_op, ilike_op, "
                "notilike_op, startswith_op, endswith_op, contains_op. "
                "Whole-document fields (source_raw, source_transform, "
                "dcatus_catalog) can't be filtered on. "
                "Example: 'status eq complete' or 'date_created gt 2024-01-01'"
            )
        }
    )
    page = Integer()
    per_page = Integer()
    paginate = Boolean()
    count = Boolean()
    order_by = String()


class OrganizationsQueryInfo(BaseQueryInfo):
    """Query input for /organizations/ endpoint."""

    pass


class HarvestSourcesQueryInfo(BaseQueryInfo):
    """Query input for /harvest_sources/ endpoint."""

    organization_id = UUID()


class HarvestJobsQueryInfo(BaseQueryInfo):
    """Query input for /harvest_jobs/ endpoint."""

    harvest_source_id = UUID()


class HarvestRecordsQueryInfo(BaseQueryInfo):
    """Query input for /harvest_records/ endpoint."""

    harvest_source_id = UUID()
    harvest_job_id = UUID()


class HarvestJobErrorsQueryInfo(BaseQueryInfo):
    """Query input for /harvest_job_errors/ endpoint."""

    harvest_job_id = UUID()


class HarvestRecordErrorsQueryInfo(BaseQueryInfo):
    """Query input for /harvest_record_errors/ endpoint."""

    harvest_job_id = UUID()
    harvest_record_id = UUID()
    severity = Enum(SEVERITY_ENUM)


class QueryInfo(BaseQueryInfo):
    """Legacy query input schema for backward compatibility."""

    harvest_job_id = UUID()
    harvest_source_id = UUID()
    severity = Enum(SEVERITY_ENUM)


class RecordInfo(Schema):
    id = UUID(required=True)
    identifier = String(required=True)
    harvest_job_id = UUID(required=True)
    harvest_source_id = UUID(required=True)
    source_hash = String()
    source_raw = String()
    source_transform = Dict()
    date_created = DateTime()
    date_finished = DateTime()
    ckan_id = String()
    action = Enum(ACTION_ENUM)
    parent_identifier = String()
    status = Enum(RECORD_STATUS_ENUM)


class SourceInfo(Schema):
    id = String(required=True)
    organization_id = UUID(required=True)
    name = String(required=True)
    url = String(required=True)
    notification_emails = List(String())
    frequency = Enum(FREQUENCY_ENUM, required=True)
    schema_type = Enum(SCHEMA_TYPE_ENUM, required=True)
    source_type = Enum(SOURCE_TYPE_ENUM, required=True)
    notification_frequency = Enum(NOTIFICATION_FREQUENCY_ENUM, required=True)
    is_locked = Boolean(required=True)
    collection_parent_url = String()
    date_next_run = DateTime()
