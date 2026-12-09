import uuid

from database.models import HarvestRecordCurrentIssue


def test_add_harvest_record_error_mirrors_current_issue(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    """Writing a harvest_record_error immediately mirrors into the current
    table too, without waiting for a full resync."""
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    interface.add_harvest_job(job_data_dcatus)
    record = interface.add_harvest_record(record_data_dcatus[2])

    error = interface.add_harvest_record_error(
        {
            "message": "a warning",
            "type": "TestException",
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_record_id": record.id,
            "severity": "warning",
        }
    )

    current_errors = (
        interface.db.query(HarvestRecordCurrentIssue)
        .filter_by(harvest_source_id=source_data_dcatus["id"])
        .all()
    )
    assert len(current_errors) == 1
    assert current_errors[0].identifier == record.identifier
    # Same id/message/severity as the harvest_record_error row, not a copy.
    assert current_errors[0].id == error.id
    assert current_errors[0].error.message == "a warning"
    assert current_errors[0].error.severity == "warning"


def test_add_harvest_record_errors_writes_and_mirrors_each_row(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    """The batch insert leaves the same error and current-issue rows as
    one add_harvest_record_error call per row."""
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    interface.add_harvest_job(job_data_dcatus)
    record = interface.add_harvest_record(record_data_dcatus[2])
    rows = [
        {
            "message": message,
            "type": "TestException",
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_record_id": record.id,
            "severity": severity,
        }
        for message, severity in [("an error", "error"), ("a warning", "warning")]
    ]

    assert len(interface.add_harvest_record_errors(rows)) == 2

    errors = interface.get_harvest_record_errors_by_record(record.id, severity=None)
    current = (
        interface.db.query(HarvestRecordCurrentIssue)
        .filter_by(harvest_source_id=source_data_dcatus["id"])
        .all()
    )
    assert sorted((e.message, e.severity) for e in errors) == [
        ("a warning", "warning"),
        ("an error", "error"),
    ]
    assert {c.id for c in current} == {e.id for e in errors}
    assert {c.identifier for c in current} == {record.identifier}


def test_add_harvest_record_errors_without_record_skips_mirror(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
):
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    interface.add_harvest_job(job_data_dcatus)

    assert interface.add_harvest_record_errors(
        [
            {
                "message": "no record",
                "type": "TestException",
                "harvest_job_id": job_data_dcatus["id"],
                "harvest_record_id": None,
                "severity": "error",
            }
        ]
    )

    assert interface.db.query(HarvestRecordCurrentIssue).count() == 0


def test_sync_current_record_issues_replaces_prior_set(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    """sync_current_record_issues replaces, not appends -- a record with no
    issues this run ends up with none in the current table."""
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    interface.add_harvest_job(job_data_dcatus)
    record = interface.add_harvest_record(record_data_dcatus[2])
    source_id = source_data_dcatus["id"]
    record_type = record.record_type
    identifier = record.identifier

    interface.add_harvest_record_error(
        {
            "message": "stale warning",
            "type": "TestException",
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_record_id": record.id,
            "severity": "warning",
        }
    )
    assert interface.get_current_record_issues_by_source(source_id, count=True) == 1

    new_record = interface.add_harvest_record(
        {
            **record_data_dcatus[2],
            "id": str(uuid.uuid4()),
            "harvest_job_id": job_data_dcatus["id"],
        }
    )
    interface.sync_current_record_issues(
        source_id, record_type, identifier, new_record.id
    )

    assert interface.get_current_record_issues_by_source(source_id, count=True) == 0


def test_sync_current_record_issues_carries_forward_latest_set(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    """A reprocessed record ends up with exactly its latest issue set --
    no duplicates, no stale leftovers from the previous run."""
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    interface.add_harvest_job(job_data_dcatus)
    record = interface.add_harvest_record(record_data_dcatus[2])
    source_id = source_data_dcatus["id"]
    record_type = record.record_type
    identifier = record.identifier

    interface.add_harvest_record_error(
        {
            "message": "first warning",
            "type": "TestException",
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_record_id": record.id,
            "severity": "warning",
        }
    )

    new_record = interface.add_harvest_record(
        {
            **record_data_dcatus[2],
            "id": str(uuid.uuid4()),
            "harvest_job_id": job_data_dcatus["id"],
        }
    )
    interface.add_harvest_record_error(
        {
            "message": "second warning",
            "type": "TestException",
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_record_id": new_record.id,
            "severity": "warning",
        }
    )
    interface.sync_current_record_issues(
        source_id, record_type, identifier, new_record.id
    )

    current_errors = (
        interface.db.query(HarvestRecordCurrentIssue)
        .filter_by(
            harvest_source_id=source_id, record_type=record_type, identifier=identifier
        )
        .all()
    )
    assert len(current_errors) == 1
    assert current_errors[0].error.message == "second warning"
    assert current_errors[0].error.harvest_record_id == new_record.id


def test_clear_current_record_issues(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    """clear_current_record_issues drops an identifier's current issues,
    e.g. because the record was deleted from the source."""
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    interface.add_harvest_job(job_data_dcatus)
    record = interface.add_harvest_record(record_data_dcatus[2])
    source_id = source_data_dcatus["id"]

    interface.add_harvest_record_error(
        {
            "message": "a warning",
            "type": "TestException",
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_record_id": record.id,
            "severity": "warning",
        }
    )
    assert interface.get_current_record_issues_by_source(source_id, count=True) == 1

    interface.clear_current_record_issues(
        source_id, record.record_type, record.identifier
    )

    assert interface.get_current_record_issues_by_source(source_id, count=True) == 0


def test_current_record_issues_removed_on_source_archive(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    interface.add_harvest_job({**job_data_dcatus, "status": "complete"})
    record = interface.add_harvest_record(record_data_dcatus[2])
    source_id = source_data_dcatus["id"]

    interface.add_harvest_record_error(
        {
            "message": "a warning",
            "type": "TestException",
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_record_id": record.id,
            "severity": "warning",
        }
    )

    _, status = interface.archive_harvest_source(source_id, "test@example.com")

    assert status == 200
    assert (
        interface.db.query(HarvestRecordCurrentIssue)
        .filter_by(harvest_source_id=source_id)
        .count()
        == 0
    )


def test_current_record_issue_cascades_on_job_delete(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    """A current-issue row's id is its harvest_record_error row's id (FK),
    so deleting the job that produced that error also removes the
    now-stale current-issue pointer instead of leaving it dangling."""
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    interface.add_harvest_job(job_data_dcatus)
    record = interface.add_harvest_record(record_data_dcatus[2])
    source_id = source_data_dcatus["id"]

    interface.add_harvest_record_error(
        {
            "message": "a warning",
            "type": "TestException",
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_record_id": record.id,
            "severity": "warning",
        }
    )
    assert interface.get_current_record_issues_by_source(source_id, count=True) == 1

    interface.delete_harvest_job(job_data_dcatus["id"])

    assert interface.get_current_record_issues_by_source(source_id, count=True) == 0


def test_get_current_record_issues_by_source_for_view(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    interface.add_harvest_job(job_data_dcatus)
    record = interface.add_harvest_record(record_data_dcatus[2])
    source_id = source_data_dcatus["id"]

    error = interface.add_harvest_record_error(
        {
            "message": "a warning",
            "type": "TestException",
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_record_id": record.id,
            "severity": "warning",
        }
    )

    records = interface.get_current_record_issues_by_source(source_id, for_view=True)
    assert len(records) == 1
    record_view = records[0]
    assert record_view["harvest_record_id"] == record.id
    assert record_view["identifier"] == record.identifier
    assert record_view["date_created"] == error.date_created
    assert len(record_view["issues"]) == 1
    issue = record_view["issues"][0]
    assert issue["type"] == "TestException"
    assert issue["severity"] == "warning"
    assert issue["messages"] == ["a warning"]


def _add_issue(interface, record_template, job_id, identifier, source_id=None):
    record = interface.add_harvest_record(
        {
            **record_template,
            "id": str(uuid.uuid4()),
            "identifier": identifier,
            "harvest_job_id": job_id,
            "harvest_source_id": source_id or record_template["harvest_source_id"],
            "status": "error",
        }
    )
    interface.add_harvest_record_error(
        {
            "message": f"{identifier} is invalid",
            "type": "ValidationException",
            "harvest_job_id": job_id,
            "harvest_record_id": record.id,
            "severity": "error",
        }
    )


def _issue_identifiers(interface, source_id):
    return {
        issue.identifier
        for issue in interface.db.query(HarvestRecordCurrentIssue).filter_by(
            harvest_source_id=source_id
        )
    }


def test_clear_current_issues_missing_from_source(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    """Issues for records the source no longer lists are cleared, even though
    those records never harvested successfully and so are never deleted."""
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    source_id = source_data_dcatus["id"]
    old_job = interface.add_harvest_job({**job_data_dcatus, "id": str(uuid.uuid4())})
    this_job = interface.add_harvest_job({**job_data_dcatus, "id": str(uuid.uuid4())})
    template = record_data_dcatus[2]

    _add_issue(interface, template, old_job.id, "gone")
    _add_issue(interface, template, old_job.id, "still-listed")
    # e.g. a record without a harvestable identifier, already handled this job
    _add_issue(interface, template, this_job.id, "Title Without Identifier")

    cleared = interface.clear_current_issues_missing_from_source(
        source_id, {("still-listed", "dataset")}, this_job.id
    )

    assert cleared == 1
    assert _issue_identifiers(interface, source_id) == {
        "still-listed",
        "Title Without Identifier",
    }


def test_clear_current_issues_missing_from_source_leaves_other_sources(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    other_source = interface.add_harvest_source(
        {
            **source_data_dcatus,
            "id": str(uuid.uuid4()),
            "name": "Other source",
            "url": "https://example.com/other-source/data.json",
        }
    )
    job = interface.add_harvest_job(job_data_dcatus)
    other_job = interface.add_harvest_job(
        {
            **job_data_dcatus,
            "id": str(uuid.uuid4()),
            "harvest_source_id": other_source.id,
        }
    )
    _add_issue(interface, record_data_dcatus[2], job.id, "gone")
    _add_issue(
        interface,
        record_data_dcatus[2],
        other_job.id,
        "gone",
        source_id=other_source.id,
    )

    interface.clear_current_issues_missing_from_source(
        source_data_dcatus["id"], set(), str(uuid.uuid4())
    )

    assert _issue_identifiers(interface, source_data_dcatus["id"]) == set()
    assert _issue_identifiers(interface, other_source.id) == {"gone"}
