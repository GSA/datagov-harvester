from unittest.mock import patch

import pytest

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


def archived_state(interface, source_id):
    interface.db.expire_all()
    source = interface.get_harvest_source(source_id)
    return source.is_archived, source.archived_by


class TestApiArchive:
    def test_purges_records(self, app, client, interface, archivable_source):
        response = client.delete(
            f"/api/v1/harvest_source/{archivable_source.id}",
            headers={"X-API-Key": app.config["API_TOKEN"]},
        )

        assert response.status_code == 200
        assert "Archived harvest source" in response.json["message"]
        assert archived_state(interface, archivable_source.id)[0] is True
        assert record_rows_for_source(interface, archivable_source.id) == PURGED

    def test_refused_with_active_job_keeps_records(
        self, app, client, interface, archivable_source, active_job
    ):
        before = record_rows_for_source(interface, archivable_source.id)

        response = client.delete(
            f"/api/v1/harvest_source/{archivable_source.id}",
            headers={"X-API-Key": app.config["API_TOKEN"]},
        )

        assert response.status_code == 409
        assert "queued or running job" in response.json["message"]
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
    def test_purges_records_and_records_actor(
        self, logged_in_client, interface, archivable_source
    ):
        response = logged_in_client.post(
            f"/harvest_source/{archivable_source.id}", data={"archive": "Archive"}
        )

        assert response.status_code == 302
        assert response.location == "/harvest_source_list/"
        assert archived_state(interface, archivable_source.id) == (
            True,
            "tester@gsa.gov",
        )
        assert record_rows_for_source(interface, archivable_source.id) == PURGED

    def test_refused_with_active_job_flashes_error_and_keeps_records(
        self, logged_in_client, interface, archivable_source, active_job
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
    def test_purges_records(self, app, interface, archivable_source):
        with patch("app.commands.source.db", interface):
            result = app.test_cli_runner().invoke(
                args=["harvest_source", "delete", archivable_source.id]
            )

        assert result.exit_code == 0
        assert "Archived harvest source" in result.output
        assert archived_state(interface, archivable_source.id) == (True, "cli-user")
        assert record_rows_for_source(interface, archivable_source.id) == PURGED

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


class TestArchivedPages:
    def test_job_page_keeps_job_summary_counts(
        self, client, interface, archivable_source, job_data_dcatus
    ):
        interface.archive_harvest_source(archivable_source.id, "test@example.com")

        response = client.get(f"/harvest_job/{job_data_dcatus['id']}")

        assert response.status_code == 200
        assert "Job Summary" in response.text
        assert "Record and error details" in response.text
        assert "have been removed to free database space" in response.text
        assert f"<td>{job_data_dcatus['records_added']}</td>" in response.text
        assert f"<td>{job_data_dcatus['records_errored']}</td>" in response.text

    def test_source_page_still_lists_jobs(
        self, client, interface, archivable_source, job_data_dcatus
    ):
        interface.archive_harvest_source(archivable_source.id, "test@example.com")

        response = client.get(f"/harvest_source/{archivable_source.id}")

        assert response.status_code == 200
        assert "This harvest source is archived" in response.text
        assert job_data_dcatus["id"] in response.text
