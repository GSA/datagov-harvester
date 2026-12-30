import uuid
from unittest.mock import patch

import pytest
from sqlalchemy import event, text

from database.models import (
    Dataset,
    HarvestJob,
    HarvestJobError,
    HarvestRecord,
)
from shared.constants import RECORD_STATUS_VALUES, RECORD_TYPE_VALUES
from tests.conftest import (
    create_record_for_dataset,
    dataset_payload,
    record_rows_for_source,
)


def test_add_harvest_source(interface, organization_data, source_data_dcatus):
    interface.add_organization(organization_data)
    source = interface.add_harvest_source(source_data_dcatus)

    assert source is not None
    assert source.name == source_data_dcatus["name"]


def test_add_harvest_source_waf_collection_no_parent_url(
    interface, organization_data, source_data_dcatus, caplog
):
    """A waf-collection source must have a non-null collection_parent_url."""
    interface.add_organization(organization_data)
    source_data_dcatus["source_type"] = "waf-collection"
    source = interface.add_harvest_source(source_data_dcatus)
    assert source is None
    assert 'violates check constraint "wafcollectionparenturl"' in caplog.text


def test_add_harvest_source_waf_collection_with_parent_url(
    interface, organization_data, source_data_dcatus
):
    """Can add a waf-collection source with parent URL."""
    interface.add_organization(organization_data)
    source_data_dcatus["source_type"] = "waf-collection"
    source_data_dcatus["collection_parent_url"] = "fake-url"
    source = interface.add_harvest_source(source_data_dcatus)
    assert source is not None


def test_add_harvest_source_document_with_collection_parent_url(
    interface, organization_data, source_data_dcatus, caplog
):
    """document harvest source cannot have collection_parent_url."""
    interface.add_organization(organization_data)
    source_data_dcatus["collection_parent_url"] = "fake-url"
    source = interface.add_harvest_source(source_data_dcatus)
    assert source is None
    assert 'violates check constraint "wafcollectionparenturl"' in caplog.text


def test_get_all_harvest_sources(interface, organization_data, source_data_dcatus):
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)

    sources = interface.get_all_harvest_sources()
    assert len(sources) > 0
    assert sources[0].name == source_data_dcatus["name"]


def test_pget_harvest_sources_order_by_name(
    interface, organization_data, source_data_dcatus
):
    """harvest_sources sort by the requested column and honor the `-` descending prefix."""
    interface.add_organization(organization_data)
    for i in range(3):
        source = source_data_dcatus.copy()
        del source["id"]
        source["name"] = f"source-{i}"
        source["url"] = f"http://localhost:80/dcatus/source-{i}.json"
        interface.add_harvest_source(source)

    ascending = interface.pget_harvest_sources(order_by="name")
    assert [s.name for s in ascending] == ["source-0", "source-1", "source-2"]

    descending = interface.pget_harvest_sources(order_by="-name")
    assert [s.name for s in descending] == ["source-2", "source-1", "source-0"]


def test_get_harvest_source(interface, organization_data, source_data_dcatus):
    interface.add_organization(organization_data)
    source = interface.add_harvest_source(source_data_dcatus)

    fetched_source = interface.get_harvest_source(source.id)
    assert fetched_source is not None
    assert fetched_source.name == source_data_dcatus["name"]


def test_update_harvest_source(interface, organization_data, source_data_dcatus):
    interface.add_organization(organization_data)
    source = interface.add_harvest_source(source_data_dcatus)

    updates = {
        "name": "Updated Test Source",
        "notification_emails": ["example@gmail.com", "another@yahoo.com"],
    }

    updated_source = interface.update_harvest_source(source.id, updates)
    assert updated_source is not None
    assert updated_source.name == updates["name"]
    assert updated_source.notification_emails == [
        "example@gmail.com",
        "another@yahoo.com",
    ]


def test_delete_harvest_source(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    # Add an organization
    interface.add_organization(organization_data)

    # Add a harvest source
    source = interface.add_harvest_source(source_data_dcatus)
    assert source is not None

    # Case 1: Harvest source has no records, so it can be archived successfully
    response = interface.archive_harvest_source(source.id, "test@example.com")
    # ruff: noqa: E501
    assert response == (
        "Archived harvest source with ID:2f2652de-91df-4c63-8b53-bfced20b276b successfully",
        200,
    )

    # Refresh the session to avoid ObjectDeletedError
    interface.db.expire_all()

    archived_source = interface.get_harvest_source(source.id)
    assert archived_source is not None
    assert archived_source.is_archived is True

    # Case 2: Harvest source has records, so archive should fail
    # Add a different harvest source with records
    source_data_2 = source_data_dcatus.copy()
    source_data_2["id"] = str(uuid.uuid4())
    source_data_2["url"] = "https://example.com/test-source-2"
    source_2 = interface.add_harvest_source(source_data_2)

    job_data_2 = job_data_dcatus.copy()
    job_data_2["id"] = str(uuid.uuid4())
    job_data_2["harvest_source_id"] = source_2.id
    job_data_2["status"] = "complete"
    interface.add_harvest_job(job_data_2)

    record_data_dcatus[0]["id"] = str(uuid.uuid4())
    record_data_dcatus[0]["ckan_id"] = "1234"
    record_data_dcatus[0]["harvest_job_id"] = job_data_2["id"]
    record_data_dcatus[0]["harvest_source_id"] = source_2.id
    record = interface.add_harvest_record(record_data_dcatus[0])

    response = interface.archive_harvest_source(source_2.id, "test@example.com")
    assert response == (
        "Failed: 1 records in the Harvest source, please clear it first.",
        409,
    )

    # Ensure the source still exists after failed archive attempt
    source_still_exists = interface.get_harvest_source(source_2.id)
    assert source_still_exists is not None

    # Case 3: Harvest source was cleared successfully which means
    # all latest records are labelled as "delete" allowing harvest source
    # archive to occur
    interface.update_harvest_record(record.id, {"action": "delete"})
    response = interface.archive_harvest_source(source_2.id, "test@example.com")
    assert response[1] == 200
    assert "Archived harvest source" in response[0]

    archived_source = interface.get_harvest_source(source_2.id)
    assert archived_source is not None
    assert archived_source.is_archived is True


def test_archive_harvest_source_purges_records_in_bulk(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
):
    """Archive must purge records with set-based DELETEs, never row by row.

    Loading every harvest_record (including source_raw) into memory, or
    emitting one DELETE per row, OOMs the web worker on large sources.
    """
    interface.add_organization(organization_data)
    source = interface.add_harvest_source(source_data_dcatus)
    interface.add_harvest_job({**job_data_dcatus, "status": "complete"})

    for i in range(50):
        record = interface.add_harvest_record(
            {
                "identifier": f"bulk-delete-{i}",
                "harvest_job_id": job_data_dcatus["id"],
                "harvest_source_id": source.id,
                "action": "delete",
                "status": "success",
                "source_raw": "x" * 1000,
            }
        )
        interface.add_harvest_record_error(
            {
                "harvest_job_id": job_data_dcatus["id"],
                "harvest_record_id": record.id,
                "message": "record is invalid",
                "type": "ValidationException",
            }
        )
    interface.db.expire_all()

    statements = []

    def record_statement(conn, cursor, statement, params, context, executemany):
        statements.append((" ".join(statement.split()).upper(), executemany))

    engine = interface.db.get_bind()
    event.listen(engine, "before_cursor_execute", record_statement)
    try:
        _, status = interface.archive_harvest_source(source.id, "test@example.com")
    finally:
        event.remove(engine, "before_cursor_execute", record_statement)

    assert status == 200
    record_deletes = [
        (s, many)
        for s, many in statements
        if s.startswith("DELETE FROM HARVEST_RECORD ")
    ]
    error_deletes = [
        (s, many)
        for s, many in statements
        if s.startswith("DELETE FROM HARVEST_RECORD_ERROR ")
    ]
    assert len(record_deletes) == 1
    assert len(error_deletes) == 1
    assert not any(many for _, many in record_deletes + error_deletes)
    assert not any(
        s.startswith("SELECT") and "HARVEST_RECORD.SOURCE_RAW" in s
        for s, _ in statements
    ), "archive loaded record payloads into memory"
    assert not any(s.startswith("DELETE FROM HARVEST_JOB") for s, _ in statements)
    assert record_rows_for_source(interface, source.id) == {
        "records": 0,
        "record_errors": 0,
        "current_issues": 0,
    }


def test_archive_harvest_source_locks_source_row(interface, archivable_source):
    statements = []

    def record_statement(conn, cursor, statement, params, context, executemany):
        statements.append(" ".join(statement.split()).upper())

    engine = interface.db.get_bind()
    event.listen(engine, "before_cursor_execute", record_statement)
    try:
        _, status = interface.archive_harvest_source(
            archivable_source.id, "test@example.com"
        )
    finally:
        event.remove(engine, "before_cursor_execute", record_statement)

    assert status == 200
    lock_index = next(
        i
        for i, s in enumerate(statements)
        if s.startswith("SELECT") and "FROM HARVEST_SOURCE" in s and "FOR UPDATE" in s
    )
    first_delete = next(
        i for i, s in enumerate(statements) if s.startswith("DELETE FROM")
    )
    assert lock_index < first_delete


def test_archive_harvest_source_with_datasets_is_refused_and_keeps_them(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
):
    """dataset.harvest_record_id cascades, so purging records would silently
    delete datasets that Clear failed to remove (and leave them in search)."""
    record = create_record_for_dataset(
        interface,
        organization_data,
        source_data_dcatus,
        {**job_data_dcatus, "status": "complete"},
        identifier="delete-source-with-dataset",
    )
    interface.insert_dataset(
        dataset_payload(
            "delete-source-with-dataset", record, organization_data, source_data_dcatus
        )
    )
    interface.update_harvest_record(record.id, {"action": "delete"})
    source_id = source_data_dcatus["id"]

    message, status = interface.archive_harvest_source(source_id, "test@example.com")

    assert status == 409
    assert message == "Failed: 1 datasets in the Harvest source, please clear it first."
    interface.db.expire_all()
    assert interface.get_harvest_source(source_id).is_archived is False
    assert (
        interface.db.query(Dataset).filter_by(harvest_source_id=source_id).count() == 1
    )
    assert record_rows_for_source(interface, source_id)["records"] == 1


def test_harvest_fk_delete_actions(interface):
    """The schema, not the ORM, is what has to carry the cascade.

    Integration tests build their schema from the models via create_all, so this
    pins the ondelete rules the OOM fix depends on. harvest_record_error's link to
    its record is deliberately SET NULL ("n") -- record errors outlive the record
    they describe -- while everything else cascades ("c").
    """
    expected = {
        "harvest_source_organization_id_fkey": "c",
        "harvest_job_harvest_source_id_fkey": "c",
        "harvest_record_harvest_job_id_fkey": "c",
        "harvest_record_harvest_source_id_fkey": "c",
        "harvest_job_error_harvest_job_id_fkey": "c",
        "harvest_record_error_harvest_job_id_fkey": "c",
        "harvest_record_error_harvest_record_id_fkey": "n",
    }

    rows = interface.db.execute(
        text("""
            SELECT conname, confdeltype
            FROM pg_constraint
            WHERE contype = 'f' AND conname = ANY(:names)
        """),
        {"names": list(expected)},
    ).all()

    assert dict(rows) == expected


def test_harvest_source_by_jobid(
    interface, organization_data, source_data_dcatus, job_data_dcatus
):
    interface.add_organization(organization_data)
    source = interface.add_harvest_source(source_data_dcatus)
    job_data_dcatus["harvest_source_id"] = source.id

    harvest_job = interface.add_harvest_job(job_data_dcatus)
    harvest_source = interface.get_harvest_source_by_jobid(harvest_job.id)

    assert source.id == harvest_source.id


def test_extract_unsupported_schema(
    interface,
    organization_data,
    source_data_waf_csdgm,
):
    """attempts to add a 'csdgm' harvest source which is unsupported"""
    interface.add_organization(organization_data)
    # we can't add the source because we use an enum for schema type
    assert interface.add_harvest_source(source_data_waf_csdgm) is None


def test_add_harvest_source_with_description(interface, organization_data):
    """Test adding harvest source with description via interface."""
    interface.add_organization(organization_data)

    source_data = {
        "organization_id": organization_data["id"],
        "name": "EPA Data",
        "url": "https://epa.gov/data.json",
        "frequency": "daily",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "on_error",
        "description": "Environmental Protection Agency open data catalog",
    }

    source = interface.add_harvest_source(source_data)
    assert source.description == "Environmental Protection Agency open data catalog"


def test_add_harvest_source_description_nullable(interface, organization_data):
    """Test that description field is nullable."""
    interface.add_organization(organization_data)

    source_data = {
        "organization_id": organization_data["id"],
        "name": "Test Source No Desc",
        "url": "https://example.com/data2.json",
        "frequency": "weekly",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "on_error",
        "description": None,
    }

    source = interface.add_harvest_source(source_data)
    assert source.description is None


def test_update_harvest_source_description(
    interface, organization_data, source_data_dcatus
):
    """Test updating harvest source description."""
    interface.add_organization(organization_data)
    source = interface.add_harvest_source(source_data_dcatus)

    updated = interface.update_harvest_source(
        source.id, {"description": "Updated description for testing"}
    )
    assert updated.description == "Updated description for testing"


def test_get_harvest_source_includes_description(
    interface, organization_data, source_data_dcatus
):
    """Test that retrieved harvest source includes description."""
    interface.add_organization(organization_data)
    source = interface.add_harvest_source(source_data_dcatus)

    # Add description via update
    interface.update_harvest_source(
        source.id, {"description": "Test description content"}
    )

    retrieved = interface.get_harvest_source(source.id)
    assert retrieved.description == "Test description content"


def test_harvest_source_has_archive_columns(interface):
    """Test HarvestSource model has archive-related columns."""
    from sqlalchemy import inspect

    from database.models import HarvestSource

    inspector = inspect(HarvestSource)
    column_names = [c.name for c in inspector.columns]

    assert "is_archived" in column_names
    assert "archived_at" in column_names
    assert "archived_by" in column_names


def test_harvest_source_archive_columns_default_values(
    interface, organization_data, source_data_dcatus
):
    """Test archive columns have correct default values for new sources."""
    interface.add_organization(organization_data)
    del source_data_dcatus["id"]
    source_data_dcatus["url"] = "https://example.com/archive-default-test"
    source = interface.add_harvest_source(source_data_dcatus)

    assert source.is_archived is False
    assert source.archived_at is None
    assert source.archived_by is None


def test_can_archive_harvest_source_success(
    interface, organization_data, source_data_dcatus
):
    """Test can_archive_harvest_source returns True when source is cleared."""
    interface.add_organization(organization_data)
    del source_data_dcatus["id"]
    source_data_dcatus["url"] = "https://example.com/can-archive-success"
    source = interface.add_harvest_source(source_data_dcatus)

    ok, message, status = interface.can_archive_harvest_source(source.id)

    assert ok is True
    assert message is None
    assert status == 200


def test_can_archive_harvest_source_not_found(interface):
    """Test can_archive_harvest_source returns False for non-existent source."""
    ok, message, status = interface.can_archive_harvest_source("nonexistent-id")

    assert ok is False
    assert message == "Harvest source not found"
    assert status == 404


def test_can_archive_harvest_source_has_records(
    interface, organization_data, source_data_dcatus, job_data_dcatus
):
    """Test can_archive_harvest_source returns False when records exist."""
    interface.add_organization(organization_data)
    del source_data_dcatus["id"]
    source_data_dcatus["url"] = "https://example.com/has-records-test"
    source = interface.add_harvest_source(source_data_dcatus)

    job_data_dcatus["harvest_source_id"] = source.id
    del job_data_dcatus["id"]
    job = interface.add_harvest_job(job_data_dcatus)

    record = interface.add_harvest_record(
        {
            "harvest_job_id": job.id,
            "harvest_source_id": source.id,
            "identifier": "test-record-1",
            "action": "create",
            "status": "success",
        }
    )

    dataset_payload_data = dataset_payload(
        "test-dataset-archive", record, organization_data, source
    )
    interface.insert_dataset(dataset_payload_data)

    ok, message, status = interface.can_archive_harvest_source(source.id)

    assert ok is False
    assert "records in the Harvest source" in message
    assert "please clear it first" in message
    assert status == 409


def test_archive_harvest_source_success(
    interface, organization_data, source_data_dcatus
):
    """Test archive_harvest_source sets archive flags and locks source."""
    from datetime import datetime, timezone

    interface.add_organization(organization_data)
    del source_data_dcatus["id"]
    source_data_dcatus["url"] = "https://example.com/archive-success"
    source = interface.add_harvest_source(source_data_dcatus)

    user_email = "test@example.com"
    before_archive = datetime.now(timezone.utc)

    message, status = interface.archive_harvest_source(source.id, user_email)

    after_archive = datetime.now(timezone.utc)

    assert status == 200
    assert "Archived harvest source" in message

    interface.db.refresh(source)

    assert source.is_archived is True
    assert source.archived_by == user_email
    assert source.is_locked is True
    assert source.archived_at is not None
    assert (
        before_archive.replace(tzinfo=None)
        <= source.archived_at
        <= after_archive.replace(tzinfo=None)
    )


def test_queue_harvest_source_archive_queues_job_and_keeps_records(
    interface, archivable_source
):
    before = record_rows_for_source(interface, archivable_source.id)

    job, message, status = interface.queue_harvest_source_archive(
        archivable_source.id, "test@example.com"
    )

    assert status == 202
    assert job.id in message
    assert (job.job_type, job.status) == ("archive", "new")
    assert interface.get_harvest_source(archivable_source.id).is_archived is False
    assert record_rows_for_source(interface, archivable_source.id) == before


def test_queue_harvest_source_archive_refuses_archived_source(
    interface, archivable_source
):
    interface.archive_harvest_source(archivable_source.id, "test@example.com")

    job, message, status = interface.queue_harvest_source_archive(
        archivable_source.id, "test@example.com"
    )

    assert job is None
    assert status == 409
    assert "already archived" in message


def test_queue_harvest_source_archive_not_found(interface):
    job, message, status = interface.queue_harvest_source_archive(
        "00000000-0000-0000-0000-000000000000", "test@example.com"
    )

    assert job is None
    assert status == 404
    assert "Harvest source not found" in message


def test_archive_harvest_source_not_found(interface):
    """Test archive_harvest_source returns 404 for non-existent source."""
    message, status = interface.archive_harvest_source(
        "nonexistent-id", "test@example.com"
    )

    assert status == 404
    assert "Harvest source not found" in message


def test_archive_harvest_source_has_records(
    interface, organization_data, source_data_dcatus, job_data_dcatus
):
    """Test archive_harvest_source returns 409 when records exist."""
    interface.add_organization(organization_data)
    del source_data_dcatus["id"]
    source_data_dcatus["url"] = "https://example.com/archive-has-records"
    source = interface.add_harvest_source(source_data_dcatus)

    job_data_dcatus["harvest_source_id"] = source.id
    del job_data_dcatus["id"]
    job = interface.add_harvest_job(job_data_dcatus)

    record = interface.add_harvest_record(
        {
            "harvest_job_id": job.id,
            "harvest_source_id": source.id,
            "identifier": "test-record-archive-fail",
            "action": "create",
            "status": "success",
        }
    )

    dataset_payload_data = dataset_payload(
        "test-dataset-archive-fail", record, organization_data, source
    )
    interface.insert_dataset(dataset_payload_data)

    message, status = interface.archive_harvest_source(source.id, "test@example.com")

    assert status == 409
    assert "records in the Harvest source" in message


def test_archive_harvest_source_removes_records(interface, archivable_source):
    assert record_rows_for_source(interface, archivable_source.id)["records"] == 2

    _, status = interface.archive_harvest_source(
        archivable_source.id, "test@example.com"
    )

    assert status == 200
    assert record_rows_for_source(interface, archivable_source.id)["records"] == 0


def test_archive_harvest_source_removes_record_errors_and_current_issues(
    interface, archivable_source
):
    before = record_rows_for_source(interface, archivable_source.id)
    assert before["record_errors"] == 2
    assert before["current_issues"] >= 1

    _, status = interface.archive_harvest_source(
        archivable_source.id, "test@example.com"
    )

    assert status == 200
    after = record_rows_for_source(interface, archivable_source.id)
    assert after["record_errors"] == 0
    assert after["current_issues"] == 0


def test_archive_harvest_source_keeps_job_summary_counts(
    interface, archivable_source, job_data_dcatus
):
    counts = (
        "records_total",
        "records_added",
        "records_updated",
        "records_deleted",
        "records_errored",
        "records_ignored",
    )
    expected = {name: job_data_dcatus[name] for name in counts}

    _, status = interface.archive_harvest_source(
        archivable_source.id, "test@example.com"
    )

    assert status == 200
    interface.db.expire_all()
    assert (
        interface.db.query(HarvestJob)
        .filter_by(harvest_source_id=archivable_source.id)
        .count()
        == 2
    )
    job = interface.db.get(HarvestJob, job_data_dcatus["id"])
    assert {name: getattr(job, name) for name in counts} == expected


def test_archive_harvest_source_flags_jobs_archived_through_unarchive(
    interface, archivable_source
):
    source_id = archivable_source.id

    interface.archive_harvest_source(source_id, "test@example.com")
    interface.unarchive_harvest_source(source_id)

    interface.db.expire_all()
    jobs = interface.db.query(HarvestJob).filter_by(harvest_source_id=source_id)
    assert jobs.count() == 2
    assert all(job.is_archived for job in jobs)


def test_archive_harvest_source_does_not_flag_other_sources_jobs(
    interface, archivable_source, source_data_dcatus_2, job_data_dcatus_2
):
    interface.add_harvest_source(source_data_dcatus_2)
    interface.add_harvest_job({**job_data_dcatus_2, "status": "complete"})

    interface.archive_harvest_source(archivable_source.id, "test@example.com")

    interface.db.expire_all()
    assert interface.get_harvest_job(job_data_dcatus_2["id"]).is_archived is False


def test_archive_harvest_source_keeps_job_errors(
    interface, archivable_source, job_data_dcatus
):
    error = interface.add_harvest_job_error(
        {
            "harvest_job_id": job_data_dcatus["id"],
            "type": "ExtractExternalException",
            "message": "connection refused",
        }
    )

    _, status = interface.archive_harvest_source(
        archivable_source.id, "test@example.com"
    )

    assert status == 200
    assert interface.db.get(HarvestJobError, error.id) is not None


def test_archive_harvest_source_leaves_other_sources_records(
    interface,
    archivable_source,
    source_data_dcatus_2,
    job_data_dcatus_2,
    record_data_dcatus_2,
):
    interface.add_harvest_source(source_data_dcatus_2)
    interface.add_harvest_job({**job_data_dcatus_2, "status": "complete"})
    other_record = interface.add_harvest_record(
        {**record_data_dcatus_2[0], "action": "delete"}
    )
    interface.add_harvest_record_error(
        {
            "harvest_job_id": job_data_dcatus_2["id"],
            "harvest_record_id": other_record.id,
            "message": "record is invalid",
            "type": "ValidationException",
        }
    )
    other_before = record_rows_for_source(interface, source_data_dcatus_2["id"])

    _, status = interface.archive_harvest_source(
        archivable_source.id, "test@example.com"
    )

    assert status == 200
    assert record_rows_for_source(interface, source_data_dcatus_2["id"]) == other_before


def test_can_archive_harvest_source_refuses_remaining_datasets(
    interface, archivable_source, organization_data
):
    deleted_record = (
        interface.db.query(HarvestRecord)
        .filter_by(harvest_source_id=archivable_source.id, action="create")
        .one()
    )
    interface.insert_dataset(
        dataset_payload(
            "dataset-left-after-clear",
            deleted_record,
            organization_data,
            archivable_source,
        )
    )

    ok, message, status = interface.can_archive_harvest_source(archivable_source.id)

    assert ok is False
    assert status == 409
    assert "please clear it first" in message


@pytest.mark.parametrize("job_status", ["new", "in_progress"])
def test_can_archive_harvest_source_refuses_active_job(
    interface, archivable_source, job_status
):
    interface.add_harvest_job(
        {"harvest_source_id": archivable_source.id, "status": job_status}
    )
    before = record_rows_for_source(interface, archivable_source.id)

    message, status = interface.archive_harvest_source(
        archivable_source.id, "test@example.com"
    )

    assert status == 409
    assert message == (
        "Failed: the Harvest source has a queued or running job, "
        "wait for it to finish."
    )
    interface.db.refresh(archivable_source)
    assert archivable_source.is_archived is False
    assert archivable_source.archived_at is None
    assert record_rows_for_source(interface, archivable_source.id) == before


@pytest.mark.parametrize("job_status", ["complete", "error"])
def test_can_archive_harvest_source_allows_finished_jobs(
    interface, archivable_source, job_status
):
    interface.add_harvest_job(
        {"harvest_source_id": archivable_source.id, "status": job_status}
    )

    assert interface.can_archive_harvest_source(archivable_source.id) == (
        True,
        None,
        200,
    )


def test_can_archive_harvest_source_ignores_other_sources(
    interface,
    archivable_source,
    organization_data,
    source_data_dcatus_2,
    job_data_dcatus_2,
):
    other_source = interface.add_harvest_source(source_data_dcatus_2)
    interface.add_harvest_job({**job_data_dcatus_2, "status": "in_progress"})
    other_record = interface.add_harvest_record(
        {
            "harvest_job_id": job_data_dcatus_2["id"],
            "harvest_source_id": other_source.id,
            "identifier": "other-live-record",
            "action": "create",
            "status": "success",
        }
    )
    interface.insert_dataset(
        dataset_payload(
            "other-source-dataset", other_record, organization_data, other_source
        )
    )

    assert interface.can_archive_harvest_source(archivable_source.id) == (
        True,
        None,
        200,
    )


def test_archive_harvest_source_with_live_records_keeps_record_data(
    interface, archivable_source, job_data_dcatus
):
    interface.add_harvest_record(
        {
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_source_id": archivable_source.id,
            "identifier": "still-live-record",
            "action": "create",
            "status": "success",
        }
    )
    before = record_rows_for_source(interface, archivable_source.id)

    message, status = interface.archive_harvest_source(
        archivable_source.id, "test@example.com"
    )

    assert status == 409
    assert "please clear it first" in message
    assert record_rows_for_source(interface, archivable_source.id) == before


def test_archive_harvest_source_removes_every_record_type_and_status(
    interface, archivable_source, job_data_dcatus
):
    for record_type in RECORD_TYPE_VALUES:
        for record_status in RECORD_STATUS_VALUES:
            interface.add_harvest_record(
                {
                    "harvest_job_id": job_data_dcatus["id"],
                    "harvest_source_id": archivable_source.id,
                    "identifier": f"{record_type}-{record_status}",
                    "record_type": record_type,
                    "action": "delete",
                    "status": record_status,
                    "source_raw": "{}",
                    "source_transform": {"title": "transformed"},
                }
            )

    _, status = interface.archive_harvest_source(
        archivable_source.id, "test@example.com"
    )

    assert status == 200
    assert record_rows_for_source(interface, archivable_source.id)["records"] == 0


def test_archive_harvest_source_sets_archive_fields_after_purge(
    interface, archivable_source
):
    _, status = interface.archive_harvest_source(
        archivable_source.id, "archiver@gsa.gov"
    )

    assert status == 200
    interface.db.refresh(archivable_source)
    assert archivable_source.is_archived is True
    assert archivable_source.is_locked is True
    assert archivable_source.archived_by == "archiver@gsa.gov"
    assert archivable_source.archived_at is not None


def test_archive_harvest_source_rolls_back_and_reraises_on_failure(
    interface, archivable_source
):
    with (
        patch.object(interface.db, "commit", side_effect=RuntimeError("db down")),
        patch.object(interface.db, "rollback") as rollback,
    ):
        with pytest.raises(RuntimeError, match="db down"):
            interface.archive_harvest_source(archivable_source.id, "test@example.com")

    rollback.assert_called_once_with()


def test_unarchive_purged_source_keeps_jobs_without_records(
    interface, archivable_source
):
    interface.archive_harvest_source(archivable_source.id, "test@example.com")

    message, status = interface.unarchive_harvest_source(archivable_source.id)

    assert status == 200
    interface.db.refresh(archivable_source)
    assert archivable_source.is_archived is False
    assert archivable_source.is_locked is False
    assert len(archivable_source.jobs) == 2
    assert record_rows_for_source(interface, archivable_source.id) == {
        "records": 0,
        "record_errors": 0,
        "current_issues": 0,
    }


def test_get_all_harvest_sources_excludes_archived(
    interface, organization_data, source_data_dcatus
):
    """Test get_all_harvest_sources excludes archived sources by default."""
    interface.add_organization(organization_data)

    del source_data_dcatus["id"]
    source_data_dcatus["url"] = "https://example.com/active-source-exclude"
    active_source = interface.add_harvest_source(source_data_dcatus)

    source_data_dcatus["name"] = "Archived Source"
    source_data_dcatus["url"] = "https://example.com/archived-source-exclude"
    archived_source = interface.add_harvest_source(source_data_dcatus)

    interface.archive_harvest_source(archived_source.id, "test@example.com")

    sources = interface.get_all_harvest_sources(include_archived=False)
    source_ids = [s.id for s in sources]

    assert active_source.id in source_ids
    assert archived_source.id not in source_ids


def test_get_all_harvest_sources_includes_archived_when_requested(
    interface, organization_data, source_data_dcatus
):
    """Test get_all_harvest_sources includes archived sources when requested."""
    interface.add_organization(organization_data)

    del source_data_dcatus["id"]
    source_data_dcatus["url"] = "https://example.com/active-source-include"
    active_source = interface.add_harvest_source(source_data_dcatus)

    source_data_dcatus["name"] = "Archived Source"
    source_data_dcatus["url"] = "https://example.com/archived-source-include"
    archived_source = interface.add_harvest_source(source_data_dcatus)

    interface.archive_harvest_source(archived_source.id, "test@example.com")

    sources = interface.get_all_harvest_sources(include_archived=True)
    source_ids = [s.id for s in sources]

    assert active_source.id in source_ids
    assert archived_source.id in source_ids


def test_get_all_harvest_sources_archived_sorted_last(
    interface, organization_data, source_data_dcatus
):
    """Test archived sources appear at end of list."""
    interface.add_organization(organization_data)

    del source_data_dcatus["id"]
    source_data_dcatus["name"] = "Active Source 1"
    source_data_dcatus["url"] = "https://example.com/active-1-sort"
    interface.add_harvest_source(source_data_dcatus)

    source_data_dcatus["name"] = "Archived Source"
    source_data_dcatus["url"] = "https://example.com/archived-mid-sort"
    archived_source = interface.add_harvest_source(source_data_dcatus)

    source_data_dcatus["name"] = "Active Source 2"
    source_data_dcatus["url"] = "https://example.com/active-2-sort"
    interface.add_harvest_source(source_data_dcatus)

    interface.archive_harvest_source(archived_source.id, "test@example.com")

    sources = interface.get_all_harvest_sources(include_archived=True)

    archived_sources = [s for s in sources if s.is_archived]
    active_sources = [s for s in sources if not s.is_archived]

    assert len(active_sources) >= 2
    assert len(archived_sources) >= 1

    first_archived_index = sources.index(archived_sources[0])
    last_active_index = sources.index(active_sources[-1])

    assert first_archived_index > last_active_index
