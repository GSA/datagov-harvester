from database.models import HarvestRecordError


def test_add_harvest_record_error(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
    record_error_data,
):
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    interface.add_harvest_job(job_data_dcatus)
    interface.add_harvest_record(record_data_dcatus[2])

    harvest_record_error = interface.add_harvest_record_error(record_error_data[0])
    assert isinstance(harvest_record_error, HarvestRecordError)
    assert harvest_record_error.message == record_error_data[0]["message"]

    harvest_record_error_from_db = interface.get_harvest_error(harvest_record_error.id)
    assert harvest_record_error.id == harvest_record_error_from_db.id
    assert (
        harvest_record_error.harvest_record_id
        == harvest_record_error_from_db.harvest_record_id
    )


def test_deleting_job_deletes_errors(
    interface_with_fixture_json,
    job_data_dcatus,
    record_error_data,
):
    """
    Test that confirms that HarvestRecordErrors are deleted on
    associated HarvestJob deletion.
    """
    interface = interface_with_fixture_json
    job_id = job_data_dcatus["id"]
    # Confirm that errors are created
    count = interface.get_harvest_record_errors_by_job(
        job_id,
        count=True,
    )
    assert count == len(record_error_data)

    # Delete harvest job with errors
    interface.delete_harvest_job(job_id)
    count = interface.get_harvest_record_errors_by_job(
        job_id,
        count=True,
    )
    # Confirm that HarvestRecordErrors are deleted
    # with the HarvestJob
    assert count == 0


def test_harvest_record_error_remains(
    interface_with_fixture_json,
    job_data_dcatus,
    record_data_dcatus,
    record_error_data,
):
    """
    Test to confirm that HarvestRecordErrors are not deleted when
    associated HarvestRecord is deleted.
    """
    interface = interface_with_fixture_json
    job_id = job_data_dcatus["id"]
    # Confirm that errors are created
    error_count = interface.pget_harvest_record_errors(
        count=True,
    )
    assert error_count == len(record_error_data)
    harvest_job_records = interface.get_harvest_records_by_job(job_id, paginate=False)

    # Confirm we have existing records and that they equal
    # the number from our baseline
    assert len(harvest_job_records) == len(record_data_dcatus)
    # Delete HarvestRecords
    for record in harvest_job_records:
        interface.delete_harvest_record(record_id=record.id)

    # Confirm no more HarvestRecords exist but we do have HarvestRecordErrors
    harvest_job_records = interface.get_harvest_records_by_job(job_id, paginate=False)
    error_count = interface.pget_harvest_record_errors(
        count=True,
    )
    assert len(harvest_job_records) != len(record_data_dcatus)
    assert error_count == len(record_error_data)


def test_endpoint_count(
    interface_with_fixture_json, job_data_dcatus, record_data_dcatus
):
    interface = interface_with_fixture_json
    job_id = job_data_dcatus["id"]
    count = interface.get_harvest_record_errors_by_job(
        job_id,
        count=True,
    )
    assert (
        count
        # two errors for each record
        == 2
        * len([record for record in record_data_dcatus if record["status"] == "error"])
        == 16
    )


def test_record_errors_by_severity(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    job = interface.add_harvest_job(job_data_dcatus)
    record = interface.add_harvest_record(record_data_dcatus[2])

    interface.add_harvest_record_error(
        {
            "message": "an error",
            "type": "TestException",
            "harvest_job_id": job.id,
            "harvest_record_id": record.id,
            "severity": "error",
        }
    )
    interface.add_harvest_record_error(
        {
            "message": "a warning",
            "type": "TestException",
            "harvest_job_id": job.id,
            "harvest_record_id": record.id,
            "severity": "warning",
        }
    )

    # by_job: default returns all issues, explicit severity narrows it
    all_issues = interface.get_harvest_record_errors_by_job(job.id, per_page=999)
    assert {e[0].severity for e in all_issues} == {"error", "warning"}
    errors = interface.get_harvest_record_errors_by_job(
        job.id, severity="error", per_page=999
    )
    assert {e[0].severity for e in errors} == {"error"}
    warnings = interface.get_harvest_record_errors_by_job(
        job.id, severity="warning", per_page=999
    )
    assert {e[0].severity for e in warnings} == {"warning"}

    # by_record: same defaulting behavior
    assert {
        e.severity for e in interface.get_harvest_record_errors_by_record(record.id)
    } == {"error"}
    assert {
        e.severity
        for e in interface.get_harvest_record_errors_by_record(record.id, severity=None)
    } == {"error", "warning"}

    # pget: default returns only errors, None returns all
    assert {
        e.severity for e in interface.pget_harvest_record_errors(paginate=False)
    } == {"error"}
    assert {
        e.severity
        for e in interface.pget_harvest_record_errors(severity=None, paginate=False)
    } == {"error", "warning"}

    # the view and CSV paths expose severity too
    view_records = interface.get_harvest_record_errors_by_job(
        job.id, for_view=True, per_page=999
    )
    assert {
        issue["severity"] for record in view_records for issue in record["issues"]
    } == {"error", "warning"}
    streamed_issues = list(interface.stream_harvest_record_errors_by_job(job.id))
    assert {issue["severity"] for issue in streamed_issues} == {"error", "warning"}


def test_record_errors_count_view_vs_total(
    interface_with_fixture_json, job_data_dcatus
):
    """
    record errors are aggregated per dataset on the harvest job page so pagination
    in the view shouldn't depend on the total record count but the number of records
    AFTER aggregation of the errors. if there's at least one record with > 1 error
    then the record view count will be lower than the total count
    """
    job_id = job_data_dcatus["id"]

    for_view_count = interface_with_fixture_json.get_harvest_record_errors_by_job(
        job_id, for_view=True, count=True
    )

    total_count = interface_with_fixture_json.get_harvest_record_errors_by_job(
        job_id, count=True
    )

    # the first record has 2 validation errors so the total count for pagination
    # will be less than the total record error count
    assert for_view_count < total_count


def test_get_harvest_record_issues(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    job = interface.add_harvest_job(job_data_dcatus)
    record = interface.add_harvest_record(record_data_dcatus[2])

    interface.add_harvest_record_error(
        {
            "message": "an error",
            "type": "TestException",
            "harvest_job_id": job.id,
            "harvest_record_id": record.id,
            "severity": "error",
        }
    )
    interface.add_harvest_record_error(
        {
            "message": "a warning",
            "type": "TestException",
            "harvest_job_id": job.id,
            "harvest_record_id": record.id,
            "severity": "warning",
        }
    )

    # returns both errors and warnings
    issues = interface.get_harvest_record_issues(job.id, per_page=999)
    assert {i[0].severity for i in issues} == {"error", "warning"}
    # honors the count kwarg
    assert interface.get_harvest_record_issues(job.id, count=True) == 2


def test_record_errors_view_includes_errors_without_a_record(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    record_data_dcatus,
):
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    job = interface.add_harvest_job(job_data_dcatus)
    record = interface.add_harvest_record(record_data_dcatus[2])

    interface.add_harvest_record_error(
        {
            "message": "an error",
            "type": "ValidationException",
            "harvest_job_id": job.id,
            "harvest_record_id": record.id,
        }
    )
    # raised before the record is stored, or left behind when it's deleted
    for identifier in ["dup-1", "dup-2"]:
        interface.add_harvest_record_error(
            {
                "message": f"Duplicate identifier '{identifier}'",
                "type": "DuplicateIdentifierException",
                "harvest_job_id": job.id,
                "harvest_record_id": None,
            }
        )

    view_records = interface.get_harvest_record_errors_by_job(
        job.id, for_view=True, per_page=999
    )
    count = interface.get_harvest_record_errors_by_job(
        job.id, for_view=True, count=True
    )

    assert count == len(view_records) == 2
    by_id = {r["harvest_record_id"]: r for r in view_records}
    assert by_id[record.id]["issues"][0]["messages"] == ["an error"]
    without_record = by_id[None]
    assert without_record["identifier"] is None
    [issue] = without_record["issues"]
    assert issue["type"] == "DuplicateIdentifierException"
    assert sorted(issue["messages"]) == [
        "Duplicate identifier 'dup-1'",
        "Duplicate identifier 'dup-2'",
    ]
