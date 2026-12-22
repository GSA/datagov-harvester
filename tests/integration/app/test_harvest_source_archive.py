from unittest.mock import patch

import pytest

from database.models import HarvestJob, HarvestJobError
from harvester.harvest import harvest_job_starter
from tests.conftest import record_rows_for_source

PURGED = {"records": 0, "record_errors": 0, "current_issues": 0}


@pytest.fixture
def active_job(interface, archivable_source):
    return interface.add_harvest_job(
        {"harvest_source_id": archivable_source.id, "status": "in_progress"}
    )


@pytest.fixture
def logged_in_client(app, client):
    app.config.update({"WTF_CSRF_ENABLED": False})
    with client.session_transaction() as sess:
        sess["user"] = "tester@gsa.gov"
    return client


@pytest.fixture
def task_start():
    with patch("app.deps.load_manager._start_job_as_task") as start:
        yield start


def archived_state(interface, source_id):
    interface.db.expire_all()
    source = interface.get_harvest_source(source_id)
    return source.is_archived, source.archived_by


def run_archive_job(interface, source_id):
    job, _, _ = interface.queue_harvest_source_archive(source_id, "tester@gsa.gov")
    job_id = job.id
    harvest_job_starter(job_id, "archive")
    return job_id


def archive_job_for(interface, source_id):
    interface.db.expire_all()
    return (
        interface.db.query(HarvestJob)
        .filter_by(harvest_source_id=source_id, job_type="archive")
        .one_or_none()
    )


class TestApiArchive:
    def test_starts_archive_job_without_purging(
        self, app, client, interface, archivable_source, task_start
    ):
        before = record_rows_for_source(interface, archivable_source.id)

        response = client.delete(
            f"/api/v1/harvest_source/{archivable_source.id}",
            headers={"X-API-Key": app.config["API_TOKEN"]},
        )

        job = archive_job_for(interface, archivable_source.id)
        assert response.status_code == 202
        assert f"Archive job {job.id} started" in response.json["message"]
        assert job.status == "in_progress"
        task_start.assert_called_once_with(job.id, "archive")
        assert archived_state(interface, archivable_source.id)[0] is False
        assert record_rows_for_source(interface, archivable_source.id) == before

    def test_refused_with_active_job_keeps_records(
        self, app, client, interface, archivable_source, active_job, task_start
    ):
        before = record_rows_for_source(interface, archivable_source.id)

        response = client.delete(
            f"/api/v1/harvest_source/{archivable_source.id}",
            headers={"X-API-Key": app.config["API_TOKEN"]},
        )

        assert response.status_code == 409
        assert "queued or running job" in response.json["message"]
        assert archive_job_for(interface, archivable_source.id) is None
        task_start.assert_not_called()
        assert archived_state(interface, archivable_source.id) == (False, None)
        assert record_rows_for_source(interface, archivable_source.id) == before

    def test_requires_authentication(self, client, interface, archivable_source):
        before = record_rows_for_source(interface, archivable_source.id)

        response = client.delete(f"/api/v1/harvest_source/{archivable_source.id}")

        assert response.status_code == 302
        assert response.location.startswith("/login")
        assert archived_state(interface, archivable_source.id) == (False, None)
        assert record_rows_for_source(interface, archivable_source.id) == before


class TestUiArchive:
    def test_starts_archive_job_and_records_actor(
        self, logged_in_client, interface, archivable_source, task_start
    ):
        response = logged_in_client.post(
            f"/harvest_source/{archivable_source.id}",
            data={"archive": "Archive"},
            follow_redirects=True,
        )

        job = archive_job_for(interface, archivable_source.id)
        assert response.request.path == f"/harvest_source/{archivable_source.id}"
        assert f"Archive job {job.id} started" in response.text
        assert archived_state(interface, archivable_source.id) == (
            False,
            "tester@gsa.gov",
        )

    def test_refused_with_active_job_flashes_error_and_keeps_records(
        self, logged_in_client, interface, archivable_source, active_job, task_start
    ):
        before = record_rows_for_source(interface, archivable_source.id)

        response = logged_in_client.post(
            f"/harvest_source/{archivable_source.id}",
            data={"archive": "Archive"},
            follow_redirects=True,
        )

        assert response.status_code == 200
        assert response.request.path == f"/harvest_source/{archivable_source.id}"
        assert "queued or running job" in response.text
        assert archived_state(interface, archivable_source.id) == (False, None)
        assert record_rows_for_source(interface, archivable_source.id) == before


class TestCliArchive:
    def test_queues_archive_job(self, app, interface, archivable_source):
        with patch("app.commands.source.db", interface):
            result = app.test_cli_runner().invoke(
                args=["harvest_source", "delete", archivable_source.id]
            )

        job = archive_job_for(interface, archivable_source.id)
        assert result.exit_code == 0
        assert f"Queued archive job {job.id}" in result.output
        assert job.status == "new"
        assert archived_state(interface, archivable_source.id) == (False, "cli-user")

    def test_refused_exits_nonzero_and_keeps_records(
        self, app, interface, archivable_source, active_job
    ):
        before = record_rows_for_source(interface, archivable_source.id)

        with patch("app.commands.source.db", interface):
            result = app.test_cli_runner().invoke(
                args=["harvest_source", "delete", archivable_source.id]
            )

        assert result.exit_code == 1
        assert "queued or running job" in result.output
        assert record_rows_for_source(interface, archivable_source.id) == before


class TestArchiveJob:
    def test_purges_records_and_archives_source(self, interface, archivable_source):
        source_id = archivable_source.id
        job, _, _ = interface.queue_harvest_source_archive(source_id, "tester@gsa.gov")
        job_id = job.id

        harvest_job_starter(job_id, "archive")

        assert archive_job_for(interface, source_id).status == "complete"
        assert archived_state(interface, source_id) == (
            True,
            "tester@gsa.gov",
        )
        assert record_rows_for_source(interface, source_id) == PURGED

    def test_marks_earlier_jobs_archived_but_not_itself(
        self, interface, archivable_source
    ):
        source_id = archivable_source.id

        run_archive_job(interface, source_id)

        interface.db.expire_all()
        archived = {
            job.job_type: job.is_archived
            for job in interface.db.query(HarvestJob).filter_by(
                harvest_source_id=source_id
            )
        }
        assert archived == {"harvest": True, "clear": True, "archive": False}

    def test_refusal_errors_job_and_keeps_records(
        self, interface, archivable_source, job_data_dcatus
    ):
        source_id = archivable_source.id
        job, _, _ = interface.queue_harvest_source_archive(source_id, "tester@gsa.gov")
        job_id = job.id
        interface.add_harvest_record(
            {
                "harvest_job_id": job_data_dcatus["id"],
                "harvest_source_id": source_id,
                "identifier": "late-record",
                "action": "create",
                "status": "success",
                "ckan_id": "late",
            }
        )
        before = record_rows_for_source(interface, source_id)

        harvest_job_starter(job_id, "archive")

        interface.db.expire_all()
        error = interface.db.query(HarvestJobError).filter_by(harvest_job_id=job_id)
        assert archive_job_for(interface, source_id).status == "error"
        assert [e.type for e in error] == ["ArchiveJobException"]
        assert archived_state(interface, source_id)[0] is False
        assert not interface.get_harvest_job(job_data_dcatus["id"]).is_archived
        assert record_rows_for_source(interface, source_id) == before


class TestArchivedPages:
    def test_job_page_keeps_job_summary_counts(
        self, client, interface, archivable_source, job_data_dcatus
    ):
        run_archive_job(interface, archivable_source.id)

        response = client.get(f"/harvest_job/{job_data_dcatus['id']}")

        assert response.status_code == 200
        assert "Job Summary" in response.text
        assert "This job has been archived" in response.text
        assert "are no longer available" in response.text
        assert f"<td>{job_data_dcatus['records_added']}</td>" in response.text
        assert f"<td>{job_data_dcatus['records_errored']}</td>" in response.text

    def test_job_page_stays_archived_after_unarchive(
        self, client, interface, archivable_source, job_data_dcatus
    ):
        source_id = archivable_source.id
        run_archive_job(interface, source_id)
        interface.unarchive_harvest_source(source_id)

        response = client.get(f"/harvest_job/{job_data_dcatus['id']}")

        assert "This job has been archived" in response.text
        assert "No record errors or warnings found." not in response.text
        assert f"<td>{job_data_dcatus['records_errored']}</td>" in response.text

    def test_never_archived_job_page_shows_record_issues(
        self, client, interface, organization_data, source_data_dcatus, job_data_dcatus
    ):
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus)
        interface.add_harvest_job(job_data_dcatus)

        response = client.get(f"/harvest_job/{job_data_dcatus['id']}")

        assert "This job has been archived" not in response.text
        assert "Record issue details" in response.text

    def test_archive_job_page_is_not_archived(
        self, client, interface, archivable_source
    ):
        job_id = run_archive_job(interface, archivable_source.id)

        response = client.get(f"/harvest_job/{job_id}")

        assert response.status_code == 200
        assert "This job has been archived" not in response.text

    def test_source_page_still_lists_jobs(
        self, client, interface, archivable_source, job_data_dcatus
    ):
        source_id = archivable_source.id
        run_archive_job(interface, source_id)

        response = client.get(f"/harvest_source/{source_id}")

        assert response.status_code == 200
        assert "This harvest source is archived" in response.text
        assert job_data_dcatus["id"] in response.text

    def test_source_page_does_not_link_archived_jobs(
        self, client, interface, archivable_source, job_data_dcatus
    ):
        source_id = archivable_source.id
        archive_job_id = run_archive_job(interface, source_id)

        response = client.get(f"/harvest_source/{source_id}")

        assert f'href="/harvest_job/{job_data_dcatus["id"]}"' not in response.text
        assert "Archived job: record details are no longer available" in (response.text)
        assert f'href="/harvest_job/{archive_job_id}"' in response.text

    def test_metrics_page_does_not_link_archived_job_errors(
        self, client, interface, archivable_source, job_data_dcatus
    ):
        interface.add_harvest_job_error(
            {
                "harvest_job_id": job_data_dcatus["id"],
                "type": "ExtractExternalException",
                "message": "connection refused",
            }
        )
        run_archive_job(interface, archivable_source.id)

        response = client.get("/metrics/")

        assert "connection refused" in response.text
        assert f'href="/harvest_job/{job_data_dcatus["id"]}"' not in response.text
        assert "Archived job: record details are no longer available" in (response.text)
