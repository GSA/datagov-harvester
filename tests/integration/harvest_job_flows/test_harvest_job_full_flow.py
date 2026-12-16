import json
import logging
import os
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

from jsonschema.exceptions import ValidationError

from database.models import Dataset, HarvestJob, HarvestRecord
from harvester.harvest import HarvestSource, check_for_more_work, harvest_job_starter
from harvester.utils.general_utils import download_file

HARVEST_SOURCE_URL = os.getenv("HARVEST_SOURCE_URL")


class TestHarvestJobFullFlow:
    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_single_record_created(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus_single_record,
    ):
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus_single_record)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus_single_record["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")
        records_to_add = download_file(
            source_data_dcatus_single_record["url"], ".json"
        )["dataset"]
        harvest_job = interface.get_harvest_job(job_id)
        assert harvest_job.status == "complete"
        assert harvest_job.records_added == len(records_to_add)
        # assert that send_notification_emails is not called because email has no errors
        assert send_notification_emails_mock.called is False

        datasets = interface.db.query(Dataset).all()
        assert len(datasets) == len(records_to_add)

        latest_records = interface.get_latest_harvest_records_by_source(
            source_data_dcatus_single_record["id"]
        )
        records_by_id = {record["id"]: record for record in latest_records}
        assert {dataset.harvest_record_id for dataset in datasets} == set(
            records_by_id.keys()
        )
        for dataset in datasets:
            assert dataset.harvest_record_id is not None
            assert dataset.harvest_source_id == source_data_dcatus_single_record["id"]
            matching_record = records_by_id[dataset.harvest_record_id]
            assert dataset.last_harvested_date == matching_record["date_finished"]

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_dcatus3_0_records_created(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus3_0,
    ):
        """AC: a valid DCAT-US 3.0 catalog is harvested into the database."""
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus3_0)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus3_0["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        harvest_job = interface.get_harvest_job(job_id)
        assert harvest_job.status == "complete"
        assert harvest_job.records_added == 3

        datasets = interface.db.query(Dataset).all()
        assert len(datasets) == 3
        for dataset in datasets:
            assert dataset.harvest_source_id == source_data_dcatus3_0["id"]
            assert dataset.harvest_record_id is not None

        object_identifier_dataset = next(
            dataset
            for dataset in datasets
            if dataset.dcat.get("title") == "Test Dataset Three"
        )
        assert object_identifier_dataset.dcat["identifier"] == {
            "@type": "Identifier",
            "@id": "https://example.gov/datasets/three",
        }

        records_from_db = interface.get_latest_harvest_records_by_source(
            source_data_dcatus3_0["id"]
        )
        record_identifiers = {record["identifier"] for record in records_from_db}
        assert "https://example.gov/datasets/three" in record_identifiers

        errors = interface.get_harvest_record_errors_by_job(job_id)
        assert any(
            "Test Dataset Four has an object 'identifier' with no usable '@id' field"
            in error[0].message
            for error in errors
        )

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_dcatus3_0_spatial_and_temporal_persisted(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus3_0_with_spatial_temporal,
    ):
        """AC: a DCAT-US 3.0 dataset with a well-formed spatial Location and a
        populated temporal PeriodOfTime array is harvested with both fields
        translated/persisted correctly (GSA/data.gov#6038)."""
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus3_0_with_spatial_temporal)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": (
                    source_data_dcatus3_0_with_spatial_temporal["id"]
                ),
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        harvest_job = interface.get_harvest_job(job_id)
        assert harvest_job.status == "complete"
        assert harvest_job.records_added == 1
        assert harvest_job.record_errors == []

        datasets = interface.db.query(Dataset).all()
        assert len(datasets) == 1
        dataset = datasets[0]
        assert dataset.harvest_source_id == (
            source_data_dcatus3_0_with_spatial_temporal["id"]
        )

        assert dataset.translated_spatial == {
            "type": "Polygon",
            "coordinates": [
                [
                    [-125.0, 24.0],
                    [-66.0, 24.0],
                    [-66.0, 50.0],
                    [-125.0, 50.0],
                    [-125.0, 24.0],
                ]
            ],
        }

        assert dataset.dcat["temporal"] == [
            {
                "@type": "PeriodOfTime",
                "startDate": "2020-01-01",
                "endDate": "2020-12-31",
            }
        ]

        # notification email was sent (configured to "always")
        assert send_notification_emails_mock.called
        # the record was added as intended (not errored)
        assert send_notification_emails_mock.call_args.args[0]["records_added"] == 1

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_dcatus3_0_dataset_and_data_service_independent(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus3_0_with_services,
    ):
        """AC: a source with both Dataset and DataService objects harvests
        each independently of the other. Each DataService also persists as
        a Dataset row (type="data_service") so it's searchable and
        displayable like a dataset."""
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus3_0_with_services)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus3_0_with_services["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        harvest_job = interface.get_harvest_job(job_id)
        assert harvest_job.status == "complete"
        assert harvest_job.records_added == 3

        datasets = interface.db.query(Dataset).all()
        assert len(datasets) == 3
        assert all(
            d.harvest_source_id == source_data_dcatus3_0_with_services["id"]
            for d in datasets
        )
        dataset_datasets = [d for d in datasets if d.type == "dataset"]
        service_datasets = [d for d in datasets if d.type == "data_service"]
        assert len(dataset_datasets) == 1
        assert {d.dcat["identifier"] for d in service_datasets} == {
            "https://example.gov/services/one",
            "https://example.gov/services/two",
        }

        records = (
            interface.db.query(HarvestRecord)
            .filter(
                HarvestRecord.harvest_source_id
                == source_data_dcatus3_0_with_services["id"]
            )
            .all()
        )
        assert len(records) == 3

        dataset_records = [r for r in records if r.record_type == "dataset"]
        service_records = [r for r in records if r.record_type == "data_service"]
        assert len(dataset_records) == 1
        assert len(service_records) == 2
        assert all(r.status == "success" for r in dataset_records)
        assert all(r.status == "success" for r in service_records)

        service_identifiers = {r.identifier for r in service_records}
        assert service_identifiers == {
            "https://example.gov/services/one",
            "https://example.gov/services/two",
        }

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_dcatus3_0_dataset_and_catalog_record_independent(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus3_0_with_records,
    ):
        """AC: a source with both Dataset and CatalogRecord objects harvests
        each independently of the other."""
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus3_0_with_records)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus3_0_with_records["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        harvest_job = interface.get_harvest_job(job_id)
        assert harvest_job.status == "complete"
        assert harvest_job.records_added == 3

        # only the Dataset record gets a Dataset row; CatalogRecord records
        # are persisted as HarvestRecords only.
        datasets = interface.db.query(Dataset).all()
        assert len(datasets) == 1
        assert datasets[0].harvest_source_id == (
            source_data_dcatus3_0_with_records["id"]
        )

        records = (
            interface.db.query(HarvestRecord)
            .filter(
                HarvestRecord.harvest_source_id
                == source_data_dcatus3_0_with_records["id"]
            )
            .all()
        )
        assert len(records) == 3

        dataset_records = [r for r in records if r.record_type == "dataset"]
        catalog_records = [r for r in records if r.record_type == "catalog_record"]
        assert len(dataset_records) == 1
        assert len(catalog_records) == 2
        assert all(r.status == "success" for r in dataset_records)
        assert all(r.status == "success" for r in catalog_records)

        record_identifiers = {r.identifier for r in catalog_records}
        assert record_identifiers == {
            "https://example.gov/catalog-records/one",
            "https://example.gov/catalog-records/two",
        }

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_dcatus3_0_service_serves_dataset_persists_with_parent(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus3_0_service_serves_dataset,
    ):
        """AC: a Dataset embedded in a DataService's servesDataset is
        harvested as a real Dataset, tagged with the service's identifier
        as its parent. The DataService itself also persists as a Dataset
        row (type="data_service") so it's searchable and displayable like
        a dataset."""
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus3_0_service_serves_dataset)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": (
                    source_data_dcatus3_0_service_serves_dataset["id"]
                ),
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        harvest_job = interface.get_harvest_job(job_id)
        assert harvest_job.status == "complete"
        assert harvest_job.records_added == 2

        datasets = interface.db.query(Dataset).all()
        assert len(datasets) == 2
        served_datasets = [d for d in datasets if d.type == "dataset"]
        service_datasets = [d for d in datasets if d.type == "data_service"]
        assert len(served_datasets) == 1
        assert served_datasets[0].dcat["identifier"] == (
            "https://example.gov/datasets/served-by-service-one"
        )
        assert served_datasets[0].dcat["isPartOf"] == "https://example.gov/services/one"
        assert len(service_datasets) == 1
        assert service_datasets[0].dcat["identifier"] == (
            "https://example.gov/services/one"
        )
        assert "isPartOf" not in service_datasets[0].dcat

        records = (
            interface.db.query(HarvestRecord)
            .filter(
                HarvestRecord.harvest_source_id
                == source_data_dcatus3_0_service_serves_dataset["id"]
            )
            .all()
        )
        dataset_record = next(r for r in records if r.record_type == "dataset")
        assert dataset_record.parent_identifier == ("https://example.gov/services/one")
        assert dataset_record.status == "success"

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_dcatus3_0_series_members_persist_with_parent(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus3_0_series_with_members,
    ):
        """AC: Datasets embedded in a DatasetSeries's seriesMember/first/last
        are harvested as real Datasets, tagged with the series' identifier
        as their parent, with first/last redundancy against seriesMember
        deduped rather than double-harvested. The DatasetSeries itself also
        persists as a Dataset row (type="data_series") so it's searchable
        and displayable like a dataset."""
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus3_0_series_with_members)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": (source_data_dcatus3_0_series_with_members["id"]),
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        harvest_job = interface.get_harvest_job(job_id)
        assert harvest_job.status == "complete"
        assert harvest_job.records_added == 3

        datasets = interface.db.query(Dataset).all()
        assert len(datasets) == 3
        member_datasets = [d for d in datasets if d.type == "dataset"]
        series_datasets = [d for d in datasets if d.type == "data_series"]
        assert {d.dcat["identifier"] for d in member_datasets} == {
            "https://example.gov/datasets/annual-report-2023",
            "https://example.gov/datasets/annual-report-2024",
        }
        assert all(
            d.dcat["isPartOf"] == "https://example.gov/series/annual-report"
            for d in member_datasets
        )
        assert len(series_datasets) == 1
        assert series_datasets[0].dcat["identifier"] == (
            "https://example.gov/series/annual-report"
        )
        assert "isPartOf" not in series_datasets[0].dcat

        records = (
            interface.db.query(HarvestRecord)
            .filter(
                HarvestRecord.harvest_source_id
                == source_data_dcatus3_0_series_with_members["id"]
            )
            .all()
        )
        assert len(records) == 3

        dataset_records = [r for r in records if r.record_type == "dataset"]
        series_records = [r for r in records if r.record_type == "data_series"]
        assert len(dataset_records) == 2
        assert len(series_records) == 1
        assert all(r.status == "success" for r in dataset_records)
        assert all(r.status == "success" for r in series_records)
        assert all(
            r.parent_identifier == "https://example.gov/series/annual-report"
            for r in dataset_records
        )
        assert series_records[0].identifier == (
            "https://example.gov/series/annual-report"
        )

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_dcatus1_1_ispartof_persists_parent(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus1_1_ispartof,
    ):
        """AC: a DCAT-US 1.1 dataset's "isPartOf" field is read as its
        parent_identifier, the same way DCAT-US 3.0 series/service
        membership is."""
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus1_1_ispartof)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus1_1_ispartof["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        harvest_job = interface.get_harvest_job(job_id)
        assert harvest_job.status == "complete"
        assert harvest_job.records_added == 2

        records = (
            interface.db.query(HarvestRecord)
            .filter(
                HarvestRecord.harvest_source_id == source_data_dcatus1_1_ispartof["id"]
            )
            .all()
        )
        assert len(records) == 2

        child_record = next(
            r
            for r in records
            if r.identifier == "https://example.gov/datasets/annual-report-2024"
        )
        parent_record = next(
            r
            for r in records
            if r.identifier == "https://example.gov/collections/annual-report"
        )
        assert child_record.parent_identifier == (
            "https://example.gov/collections/annual-report"
        )
        assert parent_record.parent_identifier is None

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_multiple_harvest_jobs(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus,
    ):
        interface.add_organization(organization_data)

        interface.add_harvest_source(source_data_dcatus)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        records_from_db = interface.get_latest_harvest_records_by_source(
            source_data_dcatus["id"]
        )

        assert len(records_from_db) == 7
        assert send_notification_emails_mock.called

        datasets = interface.db.query(Dataset).all()
        assert len(datasets) == 7

        ## create follow-up job
        interface.update_harvest_source(
            source_data_dcatus["id"],
            {"url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_2.json"},
        )

        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        records_from_db = interface.get_latest_harvest_records_by_source(
            source_data_dcatus["id"]
        )

        assert send_notification_emails_mock.called
        records_from_db_count = interface.get_latest_harvest_records_by_source_orm(
            source_data_dcatus["id"],
            count=True,
        )

        assert len(records_from_db) == records_from_db_count == 3

        datasets = interface.db.query(Dataset).all()
        assert len(datasets) == 3

        dataset_record_ids = {dataset.harvest_record_id for dataset in datasets}
        record_ids = {record["id"] for record in records_from_db}
        assert dataset_record_ids == record_ids

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_waf_iso19115_2(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_waf_iso19115_2,
        waf_datetime_filtered_internal_record,
    ):
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_waf_iso19115_2)

        harvest_job_old = interface.add_harvest_job(
            {
                "status": "complete",
                "harvest_source_id": source_data_waf_iso19115_2["id"],
            }
        )

        waf_datetime_filtered_internal_record["harvest_job_id"] = harvest_job_old.id

        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_waf_iso19115_2["id"],
            }
        )

        interface.add_harvest_record(waf_datetime_filtered_internal_record)

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")
        harvest_job = interface.get_harvest_job(job_id)

        # assert job rollup
        assert harvest_job.status == "complete"
        assert harvest_job.records_total == 6
        assert len(harvest_job.record_errors) == 3
        assert harvest_job.records_errored == 3
        assert harvest_job.records_ignored == 1

        successful_records = [
            record for record in harvest_job.records if record.status == "success"
        ]

        # all ISO records must have "geospatial" in theme
        assert all(
            "geospatial" in record.source_transform["theme"]
            for record in successful_records
        )

        assert successful_records  # at least one record should have succeeded
        for record in successful_records:
            assert isinstance(record.source_transform, dict)
            assert record.source_transform.get("identifier")

        # assert error insertion order
        errors = interface.get_harvest_record_errors_by_job(job_id)
        # the first doc ("decode_error.xml") throws a decoding error and since we can't fetch the doc
        # there's no record to associate it to so checking to make sure the error
        # exists and the message is what we expect then we remove it so the
        # proceeeding assertions work as intended.
        assert errors[0][0].type == "ExternalRecordToClass"
        assert "UnicodeDecodeError" in errors[0][0].message
        del errors[0]

        # assert harvest_record_id & type match
        for error in errors:
            harvest_record = interface.get_harvest_record(error[0].harvest_record_id)
            assert len(harvest_record.errors) == 1
            assert harvest_record.id == error[0].harvest_record_id
            assert harvest_record.errors[0].type == error[0].type

        ## assert call_args to package_create
        ## TODO this test wil eventually succeed. we can then assert call_args

        # check dataset information
        identifiers = [
            "http://localhost:80/iso_2_waf/valid_iso1.xml",
            "http://localhost:80/iso_2_waf/valid_iso2.xml",
        ]
        for i in range(len(successful_records)):
            assert successful_records[i].dataset.dcat["identifier"] == identifiers[i]

    def test_harvest_waf_iso19115_2_download_exception(
        self,
        interface,
        organization_data,
        source_data_waf_iso19115_2,
    ):
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_waf_iso19115_2)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_waf_iso19115_2["id"],
            }
        )

        job_id = harvest_job.id

        harvest_source = HarvestSource(job_id, "harvest")
        harvest_source.acquire_minimum_external_data()
        harvest_source.external_records[0][
            "identifier"
        ] = "https://localhost:1234/test.xml"

        list(harvest_source.external_records_to_process())

        harvest_job = interface.get_harvest_job(job_id)
        assert len(harvest_job.record_errors) == 1
        # xml record identifier is now used instead of the harvest source url
        assert harvest_job.record_errors[0].message.startswith(
            "Test Source (WAF ISO19115_2) https://localhost:1234/test.xml"
        )

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_iso19115_2_document(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_iso19115_2_document,
    ):
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_iso19115_2_document)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_iso19115_2_document["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")
        harvest_job = interface.get_harvest_job(job_id)

        # assert job rollup
        assert harvest_job.status == "complete"
        assert harvest_job.records_total == 1
        assert len(harvest_job.record_errors) == 0
        assert harvest_job.records_errored == 0

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_waf_collection(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_waf_collection,
    ):
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_waf_collection)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_waf_collection["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")
        harvest_job = interface.get_harvest_job(job_id)

        # assert job rollup
        assert harvest_job.status == "complete"
        assert harvest_job.records_total == 7
        assert len(harvest_job.record_errors) == 4
        assert harvest_job.records_errored == 4

        collection_parent_url = source_data_waf_collection["collection_parent_url"]
        for record in harvest_job.records:
            if record.status == "success":
                if record.identifier == collection_parent_url:
                    # the collection root itself has no parent
                    assert record.parent_identifier is None
                    continue

                assert record.parent_identifier == collection_parent_url

                # make sure the parent url is in the transformed dcat data in the dataset
                assert record.dataset.dcat["isPartOf"] == collection_parent_url
        # call on error
        assert send_notification_emails_mock.called

    @patch("harvester.harvest.assemble_validation_errors")
    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_harvest_record_updates_reported(
        self,
        send_notification_emails_mock: MagicMock,
        validation_msg_mock,
        interface,
        organization_data,
        source_data_dcatus,
        job_data_dcatus,
        single_internal_record,
    ):
        validation_msg_mock.return_value = [ValidationError("a")]

        interface.add_organization(organization_data)
        # set notification_frequency to on_error_or_update
        source_data_dcatus["notification_frequency"] = "on_error_or_update"
        interface.add_harvest_source(source_data_dcatus)
        harvest_job = interface.add_harvest_job(job_data_dcatus)

        interface.add_harvest_record(single_internal_record)

        job_id = harvest_job.id

        harvest_job_starter(job_id, "harvest")
        harvest_source = HarvestSource(job_id, "harvest")

        interface_errors = interface.get_harvest_record_errors_by_job(job_id)
        harvest_job = interface.get_harvest_job(job_id)
        job_errors = [
            error for record in harvest_job.records for error in record.errors
        ]
        assert harvest_job.status == "complete"
        assert len(interface_errors) == harvest_job.records_errored
        assert 0 == harvest_job.records_updated
        assert len(interface_errors) == len(job_errors)
        assert sorted(e[0].harvest_record_id for e in interface_errors) == sorted(
            e.harvest_record_id for e in job_errors
        )
        assert send_notification_emails_mock.call_count == 1

        harvest_job = interface.get_harvest_job(job_id)
        with patch("harvester.harvest.HarvestReporter.report") as report_mock:
            report_mock.return_value = {
                "records_total": 1,
                "records_added": 0,
                "records_updated": 1,
                "records_deleted": 0,
                "records_ignored": 0,
                "records_errored": 0,
                "records_validated": 0,
            }
            harvest_source.report()
            assert send_notification_emails_mock.call_count == 2

    @patch("harvester.utils.general_utils.uuid")
    def test_validate_same_title(
        self,
        UUIDMock,
        interface,
        organization_data,
        source_data_dcatus_same_title,
    ):
        """Validates that a harvest source with two same titled datasets will munge the second title and resolve with a different ckan_id"""
        UUIDMock.uuid4.return_value = 12345
        # ruff: noqa: E501
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus_same_title)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus_same_title["id"],
            }
        )
        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        harvest_job = interface.get_harvest_job(job_id)
        assert harvest_job.status == "complete"

        raw_source_0 = json.loads(harvest_job.records[0].source_raw)
        raw_source_1 = json.loads(harvest_job.records[1].source_raw)

        ## assert title is same
        assert raw_source_0["title"] == raw_source_1["title"]
        ## assert slug is unique
        assert (
            harvest_job.records[0].dataset_slug != harvest_job.records[1].dataset_slug
        )

        ## assert slug persists in db
        for idx, record in enumerate(harvest_job.records):
            db_record = interface.get_harvest_record(record.id)
            assert db_record.dataset.slug == harvest_job.records[idx].dataset_slug

        # now do a package_update & confirm it uses the stored slug
        ## update harvest source url to simulate harvest source updates
        interface.update_harvest_source(
            source_data_dcatus_same_title["id"],
            {"url": "http://localhost:80/dcatus/dcatus_same_title_step_2.json"},
        )
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus_same_title["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        # assert job reports correct metrics
        harvest_job = interface.get_harvest_job(job_id)
        assert harvest_job.records_updated == 1
        assert harvest_job.records_ignored == 1
        assert harvest_job.records_errored == 0

        # assert db record retains correct ckan_id & slug
        db_record = interface.get_harvest_record(harvest_job.records[0].id)
        assert db_record.action == "update"
        assert db_record.dataset.slug == "commitment-of-traders-12345"
        assert db_record.identifier == "cftc-dc2"

    def test_harvest_multiple_jobs(
        self,
        interface,
        organization_data,
        source_data_dcatus_single_record,
        caplog,
    ):
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus_single_record)
        harvest_job_doc = {
            "status": "in_progress",
            "harvest_source_id": source_data_dcatus_single_record["id"],
        }
        harvest_job1 = interface.add_harvest_job(harvest_job_doc)

        harvest_job2 = interface.add_harvest_job(harvest_job_doc)

        caplog.set_level(logging.INFO)

        harvest_job_starter(harvest_job1.id, "harvest")
        harvest_job = interface.get_harvest_job(harvest_job1.id)
        assert f"Job {harvest_job2.id} is already in progress for source" in caplog.text
        assert harvest_job.status == "error"

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    @patch("requests.get")
    def test_critical_job_error_status_not_overwritten(
        self,
        mock_get,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus_single_record,
    ):
        mock_get.return_value.status_code = 500

        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus_single_record)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus_single_record["id"],
            }
        )

        harvest_source = HarvestSource(harvest_job.id, "harvest")
        harvest_source.run_full_harvest()
        harvest_source.report()

        harvest_job = interface.get_harvest_job(harvest_job.id)
        assert harvest_job.status == "error"

        # a job-level error triggers notifications even though no individual
        # records were errored, so "on_error" sources aren't left silent
        send_notification_emails_mock.assert_called_once()
        assert send_notification_emails_mock.call_args.kwargs["job_status"] == "error"

        harvest_source.db_interface.close()

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_cant_translate_spatial(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus_cant_translate_spatial,
    ):
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus_cant_translate_spatial)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus_cant_translate_spatial["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        harvest_job = interface.get_harvest_job(job_id)

        # only successful records are returned here. just because the spatial
        # value can't be translated doesn't mean the whole record is in error
        latest_records = interface.get_latest_harvest_records_by_source(
            source_data_dcatus_cant_translate_spatial["id"]
        )
        # this shows the record is labelled as successful and not "error"
        assert len(latest_records) == 1

        assert len(harvest_job.record_errors) == 1
        assert (
            harvest_job.record_errors[0].message
            == 'unable to spatially fix [[{"WestBoundingCoordinate":-54.185,"NorthBoundingCoordinate":-3.007,"EastBoundingCoordinate":-51.798,"SouthBoundingCoordinate":-11.491}],"CARTESIAN"]'
        )
        # is_error=False keeps the record out of "error" status, and this
        # non-fatal spatial issue is stored as a warning.
        assert harvest_job.record_errors[0].severity == "warning"

        # notification email was sent (configured to "always")
        assert send_notification_emails_mock.called
        # the record was added as intended (not errored)
        assert send_notification_emails_mock.call_args.args[0]["records_added"] == 1

    @patch("harvester.harvest.HarvestSource.send_notification_emails")
    def test_can_translate_wkt_spatial(
        self,
        send_notification_emails_mock: MagicMock,
        interface,
        organization_data,
        source_data_dcatus_wkt_spatial,
    ):
        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus_wkt_spatial)
        harvest_job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus_wkt_spatial["id"],
            }
        )

        job_id = harvest_job.id
        harvest_job_starter(job_id, "harvest")

        harvest_job = interface.get_harvest_job(job_id)

        latest_records = interface.get_latest_harvest_records_by_source(
            source_data_dcatus_wkt_spatial["id"]
        )
        assert len(latest_records) == 1

        # a WKT spatial value should translate cleanly, with no warning raised
        assert harvest_job.record_errors == []

        datasets = interface.db.query(Dataset).all()
        assert len(datasets) == 1
        assert datasets[0].translated_spatial == {
            "type": "Polygon",
            "coordinates": [
                [
                    [-125.0, 24.0],
                    [-66.0, 24.0],
                    [-66.0, 50.0],
                    [-125.0, 50.0],
                    [-125.0, 24.0],
                ]
            ],
        }

        # notification email was sent (configured to "always")
        assert send_notification_emails_mock.called
        # the record was added as intended (not errored)
        assert send_notification_emails_mock.call_args.args[0]["records_added"] == 1


class TestCheckMoreWork:
    @patch("harvester.lib.cf_handler.CloudFoundryClient")
    def test_check_more_work(
        self,
        CFCMock,
        interface,
        organization_data,
        source_data_dcatus_single_record,
        monkeypatch,
    ):
        """Check more work starts another task."""
        # create_task_handler() only picks CFHandler when all three CF_* vars
        # are set; .env.sample ships CF_SERVICE_USER/CF_SERVICE_AUTH empty, so
        # without this the job starts via LocalTaskHandler and CFCMock is
        # never called.
        monkeypatch.setenv("CF_API_URL", "https://api.example.com")
        monkeypatch.setenv("CF_SERVICE_USER", "user")
        monkeypatch.setenv("CF_SERVICE_AUTH", "pass")

        interface.add_organization(organization_data)
        interface.add_harvest_source(source_data_dcatus_single_record)
        job = interface.add_harvest_job(
            {
                "status": "new",
                "harvest_source_id": source_data_dcatus_single_record["id"],
                "date_created": datetime.now() + timedelta(days=-1),
            }
        )
        job_id = job.id

        # no running tasks
        CFCMock.return_value.v3.apps._pagination.return_value = []

        check_for_more_work()
        # one task created
        start_task_mock = CFCMock.return_value.v3.tasks.create
        assert start_task_mock.call_count == 1

        interface.db.expire_all()
        job = interface.db.get(HarvestJob, job_id)

        # job in progress
        assert job.status == "in_progress"
