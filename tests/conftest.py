# ruff: noqa: E402  (imports below use_worker_database() must stay after it)
import copy
import json
import logging
import os
import tempfile
from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Generator, List
from unittest.mock import MagicMock, Mock, NonCallableMock, patch

import pytest
from click.testing import CliRunner
from dotenv import load_dotenv
from flask import Flask
from jinja2 import FileSystemLoader
from opensearchpy.exceptions import NotFoundError
from sqlalchemy import select, text
from sqlalchemy.orm import scoped_session, sessionmaker

from tests.xdist_db import drop_worker_database, use_worker_database

load_dotenv()
use_worker_database()

# isort: split
from app import create_app
from database.interface import HarvesterDBInterface
from database.models import (
    HarvestJob,
    HarvestRecord,
    HarvestRecordCurrentIssue,
    HarvestRecordError,
    HarvestSource,
    Locations,
    Organization,
    db,
)
from dcatus_validation.messages import open_json
from dcatus_validation.schema_paths import DCATUS3_COMPLETE_EXAMPLE
from harvester import engine as harvester_engine
from harvester.lib.load_manager import create_future_date
from harvester.utils.general_utils import dataset_to_hash, sort_dataset
from search.client import OpenSearchClient
from search.config import INDEX_NAME
from search.reader import OpenSearchReader
from search.writer import OpenSearchWriter

os.environ.setdefault("HARVEST_API_TOKEN", "test-harvest-api-token")

logger = logging.getLogger("pytest.conftest")

EXAMPLE_DATA = Path(__file__).parents[1] / "example_data"


def dcatus3_complete_example(**changes) -> dict:
    """A fresh copy of the upstream DCAT-US 3.0 complete example dataset, with
    changes applied; a change of None removes that field."""
    record = copy.deepcopy(open_json(DCATUS3_COMPLETE_EXAMPLE))
    record.update(changes)
    return {key: value for key, value in record.items() if value is not None}


HARVEST_SOURCE_URL = os.getenv("HARVEST_SOURCE_URL")

# ignore tests in the functional dir
collect_ignore_glob = ["functional/*"]


@pytest.fixture(scope="session", autouse=True)
def default_session_fixture():
    with (
        patch("harvester.lib.cf_handler.CloudFoundryClient"),
        patch("harvester.utils.general_utils.smtplib"),
        patch("app.deps.load_manager.start", lambda: True),
    ):
        yield


@pytest.fixture(scope="session", autouse=True)
def app() -> Generator[Any, Flask, Any]:
    app = create_app()
    app.config.update({"TESTING": True})
    return app


def pytest_sessionfinish(session, exitstatus):
    # Some modules override the app fixture, so engines are collected from
    # Flask-SQLAlchemy's per-app registry instead of a single app.
    for engines in list(db._app_engines.values()):
        for engine in engines.values():
            engine.dispose()
    harvester_engine.dispose()
    drop_worker_database()


@pytest.fixture
def mock_catalog_download(monkeypatch, tmp_path):
    """Hand HarvestSource a catalog dict in place of downloading its url."""

    def _serve(catalog: dict) -> None:
        path = tmp_path / "catalog.json"
        path.write_text(json.dumps(catalog))
        monkeypatch.setattr(
            "harvester.harvest.download_json_to_file",
            lambda url: (str(path), "utf-8"),
        )

    return _serve


@pytest.fixture(autouse=True)
def enable_named_logger_propagation():
    loggers = [
        logging.getLogger("harvest_admin"),
        logging.getLogger("harvest_runner"),
    ]
    original_propagation = {logger.name: logger.propagate for logger in loggers}

    for named_logger in loggers:
        named_logger.propagate = True

    yield

    for named_logger in loggers:
        named_logger.propagate = original_propagation[named_logger.name]


DB_TEST_DIRS = ("integration", "playwright", "scripts")
NO_DB_MESSAGE = (
    "This test reached the database without requesting a DB fixture. "
    "Add `interface` (or `session`/`dbapp`/`client`) to its arguments."
)


def _no_db_interface() -> NonCallableMock:
    # A spec'd mock rather than a bare raising object so tests can still
    # patch individual methods (e.g. patch("app.deps.db.verify_user")).
    stub = NonCallableMock(spec=HarvesterDBInterface)
    for name in dir(HarvesterDBInterface):
        if not name.startswith("_") and callable(getattr(HarvesterDBInterface, name)):
            getattr(stub, name).side_effect = RuntimeError(NO_DB_MESSAGE)
    return stub


DB_INTERFACE_TARGETS = (
    "harvester.harvest.db_interface",
    "harvester.exceptions.db_interface",
    "app.deps.db",
)
LOAD_MANAGER_INTERFACE_TARGET = "harvester.lib.load_manager.interface"


def _needs_db(request) -> bool:
    # fixturenames is the full closure, so the root client/session/interface
    # fixtures all show up as "dbapp" here; local DB-free overrides don't.
    if "dbapp" in request.fixturenames:
        return True
    test_path = request.node.path.relative_to(Path(__file__).parent)
    return test_path.parts[0] in DB_TEST_DIRS


@pytest.fixture(scope="session")
def db_schema(app):
    with app.app_context():
        db.drop_all()  # drop unconditionally in case tests errored and the db isn't clean...
        db.create_all()
    yield


@pytest.fixture()
def dbapp(app, db_schema):
    with app.app_context():
        # Rollback-based isolation won't work: many tests commit through db.session.
        db.session.remove()
        # Earlier tests can leave connections mid-transaction (e.g. harvest
        # subprocesses started by the local task handler); TRUNCATE would
        # deadlock or hang on them. This db only serves pytest, so end them.
        db.session.execute(
            text(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "AND pid <> pg_backend_pid() AND state <> 'idle'"
            )
        )
        db.session.execute(text("SET lock_timeout = '10s'"))
        tables = ", ".join(f'"{t.name}"' for t in db.metadata.sorted_tables)
        db.session.execute(text(f"TRUNCATE {tables} RESTART IDENTITY CASCADE"))
        db.session.commit()
        # Add US location, used in multiple tests
        us = Locations(
            **{
                "id": "34315",
                "type": "country",
                "name": "United States",
                "display_name": "United States",
                "the_geom": "0103000020E6100000010000000500000069ACFD9DED2E5FC0F302ECA3538B384069ACFD9DED2E5FC0D4EE5701BEB148401CB7989F1BBD50C0D4EE5701BEB148401CB7989F1BBD50C0F302ECA3538B384069ACFD9DED2E5FC0F302ECA3538B3840",  # noqa E501
                "type_order": "1",
            }
        )
        db.session.add(us)
        db.session.commit()
        yield app


@pytest.fixture()
def client(app, dbapp):
    return app.test_client()


@pytest.fixture()
def session(app, dbapp) -> Generator[Any, scoped_session, Any]:
    with app.app_context():
        connection = db.engine.connect()
        transaction = connection.begin()

        SessionLocal = sessionmaker(bind=connection, autoflush=True)
        session = scoped_session(SessionLocal)
        yield session

        session.remove()
        transaction.rollback()
        connection.close()


@pytest.fixture()
def interface(session) -> HarvesterDBInterface:
    return HarvesterDBInterface(session=session)


@pytest.fixture()
def load_manager_interface(session) -> Generator[HarvesterDBInterface, None, None]:
    load_manager_session = scoped_session(
        sessionmaker(bind=session.bind, autoflush=True)
    )
    yield HarvesterDBInterface(session=load_manager_session)
    load_manager_session.remove()


@pytest.fixture(autouse=True)
def default_function_fixture(request, monkeypatch):
    monkeypatch.delenv("ENABLE_LOCAL_DEV_LOGIN", raising=False)
    if _needs_db(request):
        interface = request.getfixturevalue("interface")
        load_manager_interface = request.getfixturevalue("load_manager_interface")
    else:
        interface = load_manager_interface = _no_db_interface()
    with ExitStack() as stack:
        for target in DB_INTERFACE_TARGETS:
            stack.enter_context(patch(target, interface))
        stack.enter_context(
            patch(LOAD_MANAGER_INTERFACE_TARGET, load_manager_interface)
        )
        yield


@pytest.fixture
def fixtures_json():
    from tests.generate_fixtures import generate_dynamic_fixtures

    return generate_dynamic_fixtures()


@pytest.fixture
def dol_distribution_json():
    file = Path(__file__).parents[0] / "distribution-examples/dol-example.json"
    with open(file, "r") as file:
        return json.load(file)


@pytest.fixture
def dcatus_long_description_json():
    file = (
        Path(__file__).parents[1] / "example_data/dcatus/dcatus_long_description.json"
    )
    with open(file, "r") as file:
        return file.read()


@pytest.fixture
def dcatus_bad_license_uri_json():
    file = Path(__file__).parents[1] / "example_data/dcatus/dcatus_bad_license_uri.json"
    with open(file, "r") as file:
        return file.read()


@pytest.fixture
def dcatus_no_identifier_json():
    file = Path(__file__).parents[1] / "example_data/dcatus/dcatus_no_identifier.json"
    with open(file, "r") as file:
        return file.read()


@pytest.fixture
def dcatus_multiple_invalid_json():
    file = (
        Path(__file__).parents[1] / "example_data/dcatus/dcatus_multiple_invalid.json"
    )
    with open(file, "r") as file:
        return file.read()


## ORGS
@pytest.fixture
def organization_data(fixtures_json) -> dict:
    return fixtures_json["organization"][0]


@pytest.fixture
def organization_data_orm(organization_data: dict) -> Organization:
    return Organization(**organization_data)


## DATASETS
@pytest.fixture
def dataset_data(fixtures_json) -> dict:
    return fixtures_json["dataset"][0]


## HARVEST SOURCES
@pytest.fixture
def source_data_dcatus(fixtures_json) -> dict:
    return fixtures_json["source"][0]


@pytest.fixture
def source_data_dcatus_orm(source_data_dcatus: dict) -> HarvestSource:
    return HarvestSource(**source_data_dcatus)


@pytest.fixture
def source_data_dcatus_2(organization_data: dict) -> dict:
    return {
        "id": "3f2652de-91df-4c63-8b53-bfced20b276b",
        "name": "Test Source 2",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_2.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0(organization_data: dict) -> dict:
    return {
        "id": "3e4b1d4a-969b-4b80-b299-407c757afe9d",
        "name": "Test Source DCAT-US 3.0",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_invalid(organization_data: dict) -> dict:
    return {
        "id": "59d4cf5b-d98b-4ff4-b10d-3bf20082478b",
        "name": "Test Source DCAT-US 3.0 (invalid)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_invalid.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_nested_catalog(organization_data: dict) -> dict:
    return {
        "id": "0d3d6d0d-6b6a-4b5e-9d6a-8f9b1a7c9d1e",
        "name": "Test Source DCAT-US 3.0 (nested catalog)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_nested_catalog.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_no_identifier(organization_data: dict) -> dict:
    return {
        "id": "7f8a2c1e-4d5b-4a9f-8e6c-1b2d3e4f5a6b",
        "name": "Test Source DCAT-US 3.0 (no identifier)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_no_identifier.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_warning(organization_data: dict) -> dict:
    return {
        "id": "c4d5e6f7-a8b9-4c0d-8e1f-2a3b4c5d6e7f",
        "name": "Test Source DCAT-US 3.0 (warnings)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_warning.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_with_services(organization_data: dict) -> dict:
    return {
        "id": "a2c4e6f8-1234-4567-89ab-cdef01234567",
        "name": "Test Source DCAT-US 3.0 (with services)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_with_services.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_service_no_identifier(organization_data: dict) -> dict:
    return {
        "id": "b3d5f7a9-2345-4678-9abc-def012345678",
        "name": "Test Source DCAT-US 3.0 (service no identifier)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_service_no_identifier.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_with_records(organization_data: dict) -> dict:
    return {
        "id": "c5e7a9b1-4567-489a-bcde-f01234567891",
        "name": "Test Source DCAT-US 3.0 (with catalog records)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_with_records.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_record_no_id(organization_data: dict) -> dict:
    return {
        "id": "d6f8b0c2-5678-49ab-cdef-012345678912",
        "name": "Test Source DCAT-US 3.0 (catalog record no @id)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_record_no_id.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_service_serves_dataset(organization_data: dict) -> dict:
    return {
        "id": "e8a0c2d4-6789-4abc-def0-123456789012",
        "name": "Test Source DCAT-US 3.0 (service serves dataset)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_service_serves_dataset.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_series_with_members(organization_data: dict) -> dict:
    return {
        "id": "f0b1c3d5-7890-4bcd-ef01-234567890124",
        "name": "Test Source DCAT-US 3.0 (series with members)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_series_with_members.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_series_no_id(organization_data: dict) -> dict:
    return {
        "id": "a1c2e4f6-8901-4cde-f012-345678901236",
        "name": "Test Source DCAT-US 3.0 (series no @id)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_series_no_id.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_series_member_also_top_level(organization_data: dict) -> dict:
    return {
        "id": "f0b1c3d5-7890-4bcd-ef01-234567890199",
        "name": "Test Source DCAT-US 3.0 (series member also top-level)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": (
            f"{HARVEST_SOURCE_URL}/dcatus/"
            "dcatus3_0_series_member_also_top_level.json"
        ),
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_with_spatial_temporal(organization_data: dict) -> dict:
    return {
        "id": "9e88e994-49c4-4462-86ce-9c453d947818",
        "name": "Test Source DCAT-US 3.0 (spatial and temporal)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_with_spatial_temporal.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus1_1_ispartof(organization_data: dict) -> dict:
    return {
        "id": "f0b1c3d5-7890-4bcd-ef01-234567890198",
        "name": "Test Source DCAT-US 1.1 (isPartOf)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus1_1_ispartof.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_same_title(organization_data: dict) -> dict:
    return {
        "id": "50301cdb-5766-46ed-8f46-ca63844315a2",
        "name": "Test Source Same Title",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_same_title.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_no_identifier(organization_data: dict) -> dict:
    return {
        "id": "48f1b0d6-ecd7-4b5f-9e5d-9e2146e21f77",
        "name": "Test Source (no identifier)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_no_identifier.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus3_0_validator_parity(organization_data: dict) -> dict:
    return {
        "id": "5f0a3c1e-2b7d-4e8a-9c6f-1d2e3f4a5b6c",
        "name": "Test Source DCAT-US 3.0 (validator parity)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus3_0_validator_parity.json",
        "schema_type": "dcatus3.0",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_validator_parity(organization_data: dict) -> dict:
    return {
        "id": "6a1b4d2f-3c8e-4f9b-8d7a-2e3f4a5b6c7d",
        "name": "Test Source DCAT-US 1.1 (validator parity)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_validator_parity.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_cant_translate_spatial(organization_data: dict) -> dict:
    return {
        "id": "b3360061-bdf6-4fb5-885f-805d90726f92",
        "name": "Test Source (cant translate spatial)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_spatial_no_translate.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_wkt_spatial(organization_data: dict) -> dict:
    return {
        "id": "1e875791-ec30-4e54-9d15-9f8ef9e93dd7",
        "name": "Test Source (wkt spatial)",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_spatial_wkt.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_waf_csdgm(organization_data: dict) -> dict:
    return {
        "id": "55dca495-3b92-4fe4-b9c5-d433cbc3c82d",
        "name": "Test Source (WAF CSDGM)",
        "notification_emails": ["wafl@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/waf/",
        "schema_type": "csdgm",
        "source_type": "waf",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_waf_iso19115_2(organization_data: dict) -> dict:
    return {
        "id": "8c3cd8c5-6174-42ef-9512-10503533c3a9",
        "name": "Test Source (WAF ISO19115_2)",
        "notification_emails": ["wafl@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/iso_2_waf/",
        "schema_type": "iso19115_2",
        "source_type": "waf",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_iso19115_2_orm(source_data_waf_iso19115_2: dict) -> HarvestSource:
    return HarvestSource(**source_data_waf_iso19115_2)


@pytest.fixture
def source_data_iso19115_2_document(organization_data: dict) -> dict:
    return {
        "id": "8c3cd8c5-6174-42ef-9512-10503533c3a8",
        "name": "Test Source (ISO19115_2 document)",
        "notification_emails": ["wafl@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/iso_2_waf/valid_iso2.xml",
        "schema_type": "iso19115_2",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_waf_collection(organization_data: dict) -> dict:
    return {
        "id": "8c3cd8c5-6174-42ef-9512-10503533c3a8",
        "name": "Test Source (Waf collection)",
        "notification_emails": ["wafl@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/iso_2_waf/",
        "schema_type": "iso19115_2",
        "source_type": "waf-collection",
        "collection_parent_url": f"{HARVEST_SOURCE_URL}/valid_iso2_parent.xml",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_invalid(organization_data: dict) -> dict:
    return {
        "id": "2bfcb047-70dc-435a-a46c-4dec5df7532d",
        "name": "Test Source ( Invalid Records )",
        "notification_emails": ["invalid@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/missing_title.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_single_record(organization_data: dict) -> dict:
    return {
        "id": "2f2652de-91df-4c63-8b53-bfced20b276b",
        "name": "Single Record Test Source",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_single_record.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "on_error",
    }


@pytest.fixture
def source_data_dcatus_single_record_non_federal(organization_data: dict) -> dict:
    return {
        "id": "2f2652de-91df-4c63-8b53-bfced20b276b",
        "name": "Single Record Test Source",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_single_record_non-federal.json",
        "schema_type": "dcatus1.1: non-federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_bad_license_uri(organization_data: dict) -> dict:
    return {
        "id": "2f2652de-91df-4c63-8b53-bfced20b276b",
        "name": "Single Record Test Source",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_bad_license_uri.json",
        "schema_type": "dcatus1.1: non-federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_multiple_invalid(organization_data: dict) -> dict:
    return {
        "id": "2f2652de-91df-4c63-8b53-bfced20b276b",
        "name": "Single Record Test Source",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_multiple_invalid.json",
        "schema_type": "dcatus1.1: non-federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_bad_url(organization_data: dict) -> dict:
    return {
        "id": "b059e587-a4a1-422e-825a-830b4913dbfb",
        "name": "Bad URL Source",
        "notification_emails": ["bad@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/bad_url.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_invalid_records(organization_data) -> dict:
    return {
        "id": "8e7f539b-0a83-43ad-950e-3976bb11a425",
        "name": "Invalid Record Source",
        "notification_emails": ["invalid_record@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": "http://localhost/dcatus/missing_title.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_long_description(organization_data: dict) -> dict:
    return {
        "id": "2f2652de-91df-4c63-8b53-bfced20b276c",
        "name": "Long Description Test Source",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_long_description.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


@pytest.fixture
def source_data_dcatus_none_value(organization_data: dict) -> dict:
    return {
        "id": "2f2652de-91df-4c63-8b53-bfced20b276c",
        "name": "Modified Null Test Source",
        "notification_emails": ["email@example.com"],
        "organization_id": organization_data["id"],
        "frequency": "daily",
        "url": f"{HARVEST_SOURCE_URL}/dcatus/dcatus_with_none.json",
        "schema_type": "dcatus1.1: federal",
        "source_type": "document",
        "notification_frequency": "always",
    }


## HARVEST JOBS
@pytest.fixture
def job_data_dcatus(fixtures_json) -> dict:
    return fixtures_json["job"][0]


@pytest.fixture
def job_data_new(fixtures_json) -> dict:
    return [job for job in fixtures_json["job"] if job["status"] == "new"][0]


@pytest.fixture
def job_data_dcatus_orm(job_data_dcatus: dict) -> HarvestJob:
    return HarvestJob(**job_data_dcatus)


@pytest.fixture
def job_data_dcatus_2(source_data_dcatus_2: dict) -> dict:
    return {
        "id": "392ac4b3-79a6-414b-a2b3-d6c607d3b8d4",
        "status": "new",
        "harvest_source_id": source_data_dcatus_2["id"],
    }


@pytest.fixture
def job_data_dcatus3_0(source_data_dcatus3_0: dict) -> dict:
    return {
        "id": "d6141347-e91c-41a3-9754-8c1e354b6bb2",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_nested_catalog(
    source_data_dcatus3_0_nested_catalog: dict,
) -> dict:
    return {
        "id": "1f2e3d4c-5b6a-7980-8f1e-2d3c4b5a6978",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_nested_catalog["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_invalid(source_data_dcatus3_0_invalid: dict) -> dict:
    return {
        "id": "1b3c74e2-71d9-460b-bfcf-5e96c1ab345f",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_invalid["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_no_identifier(source_data_dcatus3_0_no_identifier: dict) -> dict:
    return {
        "id": "8a9b0c1d-2e3f-4a5b-9c8d-7e6f5a4b3c2d",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_no_identifier["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_warning(source_data_dcatus3_0_warning: dict) -> dict:
    return {
        "id": "e5f6a7b8-c9d0-4e1f-8a2b-3c4d5e6f7a8b",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_warning["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_with_services(
    source_data_dcatus3_0_with_services: dict,
) -> dict:
    return {
        "id": "c4e6a8b0-3456-4789-abcd-ef0123456789",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_with_services["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_service_no_identifier(
    source_data_dcatus3_0_service_no_identifier: dict,
) -> dict:
    return {
        "id": "d5f7b9a1-4567-489a-bcde-f01234567890",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_service_no_identifier["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_with_records(
    source_data_dcatus3_0_with_records: dict,
) -> dict:
    return {
        "id": "e7a9c1d3-6789-4abc-def0-123456789123",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_with_records["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_record_no_id(
    source_data_dcatus3_0_record_no_id: dict,
) -> dict:
    return {
        "id": "f8b0d2e4-789a-4bcd-ef01-234567891234",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_record_no_id["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_service_serves_dataset(
    source_data_dcatus3_0_service_serves_dataset: dict,
) -> dict:
    return {
        "id": "f9b1d3e5-789a-4bcd-ef01-234567890123",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_service_serves_dataset["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_series_with_members(
    source_data_dcatus3_0_series_with_members: dict,
) -> dict:
    return {
        "id": "a1c2e4f6-8901-4cde-f012-345678901235",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_series_with_members["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_series_no_id(
    source_data_dcatus3_0_series_no_id: dict,
) -> dict:
    return {
        "id": "b2d3f5a7-9012-4def-0123-456789012347",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_series_no_id["id"],
    }


@pytest.fixture
def job_data_dcatus3_0_series_member_also_top_level(
    source_data_dcatus3_0_series_member_also_top_level: dict,
) -> dict:
    return {
        "id": "a1c2e4f6-8901-4cde-f012-345678901299",
        "status": "new",
        "harvest_source_id": (source_data_dcatus3_0_series_member_also_top_level["id"]),
    }


@pytest.fixture
def job_data_dcatus3_0_with_spatial_temporal(
    source_data_dcatus3_0_with_spatial_temporal: dict,
) -> dict:
    return {
        "id": "0fc09b6e-2e0e-4adb-a5ec-f728da229b0d",
        "status": "new",
        "harvest_source_id": source_data_dcatus3_0_with_spatial_temporal["id"],
    }


@pytest.fixture
def job_data_dcatus_no_identifier(source_data_dcatus_no_identifier: dict) -> dict:
    return {
        "id": "b9457afe-d5a3-48e3-ab97-2e9f728013a1",
        "status": "new",
        "harvest_source_id": source_data_dcatus_no_identifier["id"],
    }


@pytest.fixture
def job_data_waf_iso19115_2(source_data_waf_iso19115_2: dict) -> dict:
    return {
        "id": "83c431e6-0f53-4471-8003-b6afc0541101",
        "status": "new",
        "harvest_source_id": source_data_waf_iso19115_2["id"],
    }


@pytest.fixture
def job_data_dcatus_invalid(source_data_dcatus_invalid: dict) -> dict:
    return {
        "id": "59df7ba5-102d-4ae3-abd6-01b7eb26a338",
        "status": "new",
        "harvest_source_id": source_data_dcatus_invalid["id"],
    }


@pytest.fixture
def job_data_dcatus_bad_url(source_data_dcatus_bad_url: dict) -> dict:
    return {
        "id": "707aee7b-bf72-4e07-a5fc-68980765b214",
        "status": "new",
        "harvest_source_id": source_data_dcatus_bad_url["id"],
    }


@pytest.fixture
def job_data_dcatus_non_federal(
    source_data_dcatus_single_record_non_federal: dict,
) -> dict:
    return {
        "id": "34dce1c4-dfab-4426-af11-21accfd0ef34",
        "status": "new",
        "harvest_source_id": source_data_dcatus_single_record_non_federal["id"],
    }


@pytest.fixture
def source_data_dcatus_invalid_records_job(
    source_data_dcatus_invalid_records: dict,
) -> dict:
    return {
        "id": "2b57046b-cfda-4a37-bf84-a4766a54a743",
        "status": "new",
        "harvest_source_id": source_data_dcatus_invalid_records["id"],
    }


@pytest.fixture
def job_data_dcatus_long_description(
    source_data_dcatus_long_description: dict,
) -> dict:
    return {
        "id": "2b57046b-cfda-4a37-bf84-a4766a54a744",
        "status": "new",
        "harvest_source_id": source_data_dcatus_long_description["id"],
    }


## HARVEST JOB ERRORS
@pytest.fixture
def job_error_data(fixtures_json) -> dict:
    return fixtures_json["job_error"][0]


## HARVEST RECORDS
@pytest.fixture
def record_data_dcatus(fixtures_json) -> List[dict]:
    return fixtures_json["record"]


@pytest.fixture
def record_data_dcatus_2(job_data_dcatus_2):
    return [
        {
            "id": "72bae4b2-336e-49df-bc4c-410dc73dc316",
            "identifier": "test_identifier-2",
            "harvest_job_id": job_data_dcatus_2["id"],
            "harvest_source_id": job_data_dcatus_2["harvest_source_id"],
            "action": "create",
            "status": "error",
            "source_raw": "example data 2",
        }
    ]


## HARVEST RECORD ERRORS
@pytest.fixture
def record_error_data(fixtures_json) -> List[dict]:
    return fixtures_json["record_error"]


@pytest.fixture
def record_error_data_2(record_data_dcatus_2) -> dict:
    return [
        {
            "harvest_record_id": record_data_dcatus_2[0]["id"],
            "harvest_job_id": record_data_dcatus_2[0]["harvest_job_id"],
            "message": "record is invalid",
            "type": "ValidationException",
        }
    ]


@pytest.fixture
def duplicated_identifier_records():
    return [
        {
            "identifier": "GSA-2015-02-26-1",
            "title": "Networx Business Volume FY2013, 3rd Qtr",
            "description": "Original dataset",
            "accessLevel": "public",
            "modified": "2019-06-12",
        },
        {
            "identifier": "GSA-2015-02-26-1",
            "title": "Duplicate Dataset",
            "description": "This is first duplicate of the dataset above.",
            "accessLevel": "public",
            "modified": "2019-07-01",
        },
        {
            "identifier": "GSA-2015-02-26-1",
            "title": "Duplicate Dataset",
            "description": "This is second duplicate of the dataset above.",
            "accessLevel": "public",
            "modified": "2019-08-01",
        },
    ]


@pytest.fixture
def interface_no_jobs(interface, organization_data, source_data_dcatus):
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)

    return interface


@pytest.fixture
def interface_with_fixture_json(
    interface_no_jobs,
    job_data_dcatus,
    job_error_data,
    record_data_dcatus,
    record_error_data,
):
    interface_no_jobs.add_harvest_job(job_data_dcatus)
    interface_no_jobs.add_harvest_job_error(job_error_data)
    for record in record_data_dcatus:
        interface_no_jobs.add_harvest_record(record)
    for error in record_error_data:
        interface_no_jobs.add_harvest_record_error(error)

    return interface_no_jobs


@pytest.fixture
def interface_with_multiple_sources(
    interface_with_fixture_json,
    source_data_dcatus_2,
    job_data_dcatus_2,
    record_data_dcatus_2,
    record_error_data_2,
):
    interface_with_fixture_json.add_harvest_source(source_data_dcatus_2)
    interface_with_fixture_json.add_harvest_job(job_data_dcatus_2)
    for record in record_data_dcatus_2:
        interface_with_fixture_json.add_harvest_record(record)
    for error in record_error_data_2:
        interface_with_fixture_json.add_harvest_record_error(error)

    return interface_with_fixture_json


@pytest.fixture
def interface_with_multiple_jobs(interface_no_jobs, source_data_dcatus):
    statuses = ["new", "in_progress", "complete", "error"]
    frequencies = ["daily", "monthly"]
    jobs = [
        {
            "status": status,
            "harvest_source_id": source_data_dcatus["id"],
            "date_created": create_future_date(frequency),
        }
        for status in statuses
        for frequency in frequencies
    ]
    jobs_2 = [
        {
            "status": status,
            "harvest_source_id": source_data_dcatus["id"],
        }
        for status in statuses
    ]

    for job in jobs + jobs_2:
        interface_no_jobs.add_harvest_job(job)

    return interface_no_jobs


@pytest.fixture
def latest_records(
    source_data_dcatus, source_data_dcatus_2, job_data_dcatus, job_data_dcatus_2
):
    return [
        {
            "identifier": "a",
            "date_created": "2024-01-01T00:00:00.001Z",
            "source_raw": "data",
            "status": "success",
            "action": "create",
            "harvest_source_id": source_data_dcatus["id"],
            "harvest_job_id": job_data_dcatus["id"],
        },
        {
            "identifier": "a",
            "date_created": "2024-03-01T00:00:00.001Z",
            "source_raw": "data_1",
            "status": "success",
            "action": "update",
            "harvest_source_id": source_data_dcatus["id"],
            "harvest_job_id": job_data_dcatus["id"],
        },
        {
            "identifier": "b",
            "date_created": "2024-03-01T00:00:00.001Z",
            "source_raw": "data_10",
            "status": "success",
            "action": "create",
            "harvest_source_id": source_data_dcatus["id"],
            "harvest_job_id": job_data_dcatus["id"],
        },
        {
            "identifier": "b",
            "date_created": "2022-05-01T00:00:00.001Z",
            "source_raw": "data_30",
            "status": "error",
            "action": "update",
            "harvest_source_id": source_data_dcatus["id"],
            "harvest_job_id": job_data_dcatus["id"],
        },
        {
            "identifier": "c",
            "date_created": "2024-05-01T00:00:00.001Z",
            "source_raw": "data_12",
            "status": "success",
            "action": "create",
            "harvest_source_id": source_data_dcatus["id"],
            "harvest_job_id": job_data_dcatus["id"],
        },
        {
            "identifier": "d",
            "date_created": "2024-05-01T00:00:00.001Z",
            "source_raw": "data_2",
            "status": "success",
            "action": "delete",
            "harvest_source_id": source_data_dcatus["id"],
            "harvest_job_id": job_data_dcatus["id"],
        },
        {
            "identifier": "d",
            "date_created": "2024-04-01T00:00:00.001Z",
            "source_raw": "data_5",
            "status": "success",
            "action": "create",
            "harvest_source_id": source_data_dcatus["id"],
            "harvest_job_id": job_data_dcatus["id"],
        },
        {
            "identifier": "e",
            "date_created": "2024-04-01T00:00:00.001Z",
            "source_raw": "data_123",
            "status": "success",
            "action": "create",
            "harvest_source_id": source_data_dcatus["id"],
            "harvest_job_id": job_data_dcatus["id"],
        },
        {
            "identifier": "e",
            "date_created": "2024-04-02T00:00:00.001Z",
            "source_raw": "data_123",
            "status": "success",
            "action": "delete",
            "harvest_source_id": source_data_dcatus["id"],
            "harvest_job_id": job_data_dcatus["id"],
        },
        {
            "identifier": "e",
            "date_created": "2024-04-03T00:00:00.001Z",
            "source_raw": "data_123",
            "status": "success",
            "action": "create",
            "harvest_source_id": source_data_dcatus["id"],
            "harvest_job_id": job_data_dcatus["id"],
        },
        {
            "identifier": "f",
            "date_created": "2024-04-03T00:00:00.001Z",
            "source_raw": "data_123",
            "status": "success",
            "action": "create",
            # different harvest source and job
            "harvest_source_id": source_data_dcatus_2["id"],
            "harvest_job_id": job_data_dcatus_2["id"],
        },
        {
            "identifier": "f",
            "date_created": "2024-04-04T00:00:00.001Z",
            "source_raw": "data_123456",
            "status": "success",
            "action": "update",
            "harvest_source_id": source_data_dcatus_2["id"],
            "harvest_job_id": job_data_dcatus_2["id"],
        },
    ]


@pytest.fixture
def internal_compare_data(job_data_dcatus: dict) -> dict:
    # ruff: noqa: E501
    return {
        "job_id": job_data_dcatus["id"],
        "harvest_source_id": job_data_dcatus["harvest_source_id"],
        "records": [
            {
                "contactPoint": {
                    "fn": "Harold W. Hild",
                    "hasEmail": "mailto:hhild@CFTC.GOV",
                },
                "describedBy": "https://www.cftc.gov/MarketReports/CommitmentsofTraders/ExplanatoryNotes/index.htm",
                "description": "COT reports provide a breakdown of each Tuesday's open interest for futures and options on futures market in which 20 or more traders hold positions equal to or above the reporting levels established by CFTC",
                "distribution": [
                    {
                        "accessURL": "https://www.cftc.gov/MarketReports/CommitmentsofTraders/index.htm"
                    }
                ],
                "modified": "R/P1W",
                "programCode": ["000:000"],
                "publisher": {
                    "name": "U.S. Commodity Futures Trading Commission",
                    "subOrganizationOf": {"name": "U.S. Government"},
                },
                "title": "Commitment of Traders",
                "accessLevel": "public",
                "bureauCode": ["339:00"],
                "identifier": "cftc-dc10",
                "keyword": ["commitment of traders", "cot", "open interest"],
            },
            {
                "accessLevel": "public",
                "bureauCode": ["339:00"],
                "contactPoint": {
                    "fn": "Harold W. Hild",
                    "hasEmail": "mailto:hhild@CFTC.GOV",
                },
                "describedBy": "https://www.cftc.gov/MarketReports/BankParticipationReports/ExplanatoryNotes/index.htm",
                "description": "The Bank Participation Report (BPR), developed by the Division of Market Oversight to provide the U.S. banking authorities and the Bank for International Settlements (BIS, located in Basel, Switzerland) aggregate large-trader positions of banks participating in various financial and non-financial commodity futures.",
                "distribution": [
                    {
                        "accessURL": "https://www.cftc.gov/MarketReports/BankParticipationReports/index.htm"
                    }
                ],
                "identifier": "cftc-dc2",
                "keyword": ["bank participation report", "bpr", "banking", "new value"],
                "modified": "R/P1M",
                "programCode": ["000:000"],
                "publisher": {
                    "name": "U.S. Commodity Futures Trading Commission",
                    "subOrganizationOf": {"name": "U.S. Government"},
                },
                "title": "Bank Participation Reports",
            },
        ],
    }


@pytest.fixture
def single_internal_record(internal_compare_data):
    record = internal_compare_data["records"][0]
    return {
        "identifier": record["identifier"],
        "harvest_job_id": internal_compare_data["job_id"],
        "harvest_source_id": internal_compare_data["harvest_source_id"],
        "source_hash": dataset_to_hash(sort_dataset(record)),
        "status": "success",
        "action": "create",
    }


@pytest.fixture
def waf_datetime_filtered_internal_record(source_data_waf_iso19115_2):
    return {
        "harvest_source_id": source_data_waf_iso19115_2["id"],
        "identifier": "http://localhost:80/iso_2_waf/to_be_filtered_by_datetime.xml",
        "date_finished": datetime.now(),
        "source_hash": "a",
        "status": "success",
        "action": "create",
    }


@pytest.fixture
def dhl_cf_task_data() -> dict:
    return {
        "task_id": "cf_task_integration",
        "command": "/usr/bin/sleep 60",
    }


@pytest.fixture
def iso19115_2_transform() -> dict:
    return {
        "@type": "dcat:Dataset",
        "title": "Bringing Wetlands to Market: Expanding Blue Carbon Implementation - NERRS/NSC(NERRS Science Collaborative)",
        "description": "Blue carbon storage – carbon sequestration in coastal wetlands – can help coastal managers and policymakers achieve broader wetlands management, restoration, and conservation goals, in part by securing payment for carbon credits. Despite considerable interest in bringing wetland restoration projects to market, the transaction costs related to quantifying greenhouse gas fluxes and carbon storage in restored marsh has been a significant limiting factor to realizing these projects. The Waquoit Bay National Estuarine Research Reserve has been at the forefront of blue carbon research and end user engagement. Building on the efforts of a previous project, Bringing Wetlands to Market in Massachusetts, this project developed a verified and generalized model that can be used across New England and the mid-Atlantic East Coast to assess and predict greenhouse gas fluxes and potential wetland carbon across a wide\nenvironmental gradient using a small set of readily available data. Using this model, the project conducted a first-of-its-kind market feasibility assessment for the Herring River Restoration Project, one of the largest potential wetland restoration projects in New England. The project team developed targeted tools and education programs for coastal managers, decision makers, and teachers. These efforts have built an understanding of blue carbon and the capacity to integrate blue carbon considerations into restoration and management decisions.",
        "keyword": [
            "EARTH SCIENCE > BIOSPHERE > ECOSYSTEMS > MARINE ECOSYSTEMS > COASTAL",
            "EARTH SCIENCE > HUMAN DIMENSIONS > ENVIRONMENTAL GOVERNANCE/MANAGEMENT",
            "EARTH SCIENCE > LAND SURFACE > LANDSCAPE > RECLAMATION/REVEGETATION/RESTORATION",
            "EARTH SCIENCE > BIOSPHERE > AQUATIC ECOSYSTEMS > WETLANDS > ESTUARINE WETLANDS",
            "blue carbon",
            "carbon sequestration",
            "coastal wetlands",
            "Waquoit Bay NERR, MA",
            "DOC/NOAA/NOS/OCM > Office of Coastal Management, National Ocean Service, NOAA, U.S. Department of Commerce",
            "NERRS",
        ],
        "modified": "2024-02-29T00:00:00.000+00:00",
        "publisher": {
            "@type": "org:Organization",
            "name": "Office for Coastal Management",
        },
        "contactPoint": {
            "@type": "vcard:Contact",
            "fn": "Office for Coastal Management",
            "hasEmail": "mailto:test@gmail.com",
        },
        "identifier": "gov.noaa.nmfs.inport:47598",
        "accessLevel": "non-public",
        "distribution": [
            {
                "@type": "dcat:Distribution",
                "description": "Continuous Monitoring Data From Herring River Wetlands, Cape Cod, Massachusetts, 2015 to January 2020",
                "accessURL": "https://www.sciencebase.gov/catalog/item/5eab1f3582cefae35a225504",
                "mediaType": "text/html",
                "title": "https://www.sciencebase.gov/catalog/item/5eab1f3582cefae35a225504",
            },
            {
                "@type": "dcat:Distribution",
                "description": "Datasets have been archived and will be made publicly available in September 2021 at the CCRCN Carbon Atlas. Prior to fall 2021, individuals may reach out to Dr. Jim Tang, Associate Scientist, Marine Biological Laboratory (jtang@mbl.edu) to discuss potential applications and request access to the data.",
                "accessURL": "https://serc.si.edu/coastalcarbon",
                "mediaType": "text/html",
                "title": "https://serc.si.edu/coastalcarbon",
            },
            {
                "@type": "dcat:Distribution",
                "description": "The data are being released in two waves, coincident with two separate papers in 2021. Prior to fall 2021, individuals may reach out to Meagan Eagle, Ph.D. / Research Scientist, U.S. Geological Survey Woods Hole Coastal and Marine Science Center, mgonneea@usgs.gov to discuss potential applications and access to the data.",
                "accessURL": "https://www.sciencebase.gov/catalog/item/5a748e35e4b00f54eb19f96c",
                "mediaType": "text/html",
                "title": "https://www.sciencebase.gov/catalog/item/5a748e35e4b00f54eb19f96c",
            },
            {
                "@type": "dcat:Distribution",
                "description": "This site provides a project overview and links to all associated products, including data.",
                "accessURL": "http://www.nerrssciencecollaborative.org/project/Rassman15",
                "mediaType": "text/html",
                "title": "http://www.nerrssciencecollaborative.org/project/Rassman15",
            },
            {
                "@type": "dcat:Distribution",
                "description": "NOAA Data Management Plan for this record on InPort.",
                "downloadURL": "https://www.fisheries.noaa.gov/inportserve/waf/noaa/nos/ocm/dmp/pdf/47598.pdf",
                "mediaType": "placeholder/value",
                "title": "NOAA Data Management Plan (DMP)",
            },
            {
                "@type": "dcat:Distribution",
                "description": "Global Change Master Directory (GCMD). 2024. GCMD Keywords, Version 19. Greenbelt, MD: Earth Science Data and Information System, Earth Science Projects Division, Goddard Space Flight Center (GSFC), National Aeronautics and Space Administration (NASA). URL (GCMD Keyword Forum Page): https://forum.earthdata.nasa.gov/app.php/tag/GCMD+Keywords",
                "accessURL": "https://forum.earthdata.nasa.gov/app.php/tag/GCMD%2BKeywords",
                "mediaType": "text/html",
                "title": "GCMD Keyword Forum Page",
            },
            {
                "@type": "dcat:Distribution",
                "description": "View the complete metadata record on InPort for more information about this dataset.",
                "accessURL": "https://www.fisheries.noaa.gov/inport/item/47598",
                "mediaType": "text/html",
                "title": "Full Metadata Record",
            },
        ],
        "license": "https://creativecommons.org/publicdomain/zero/1.0/",
        "rights": "otherRestrictions, unclassified",
        "spatial": "-70.482,41.544,-70.555,41.64",
        "temporal": "2015-09-01T00:00:00+00:00/2019-09-01T00:00:00+00:00",
        "language": [],
        "references": [
            "https://www.fisheries.noaa.gov/inportserve/waf/noaa/nos/ocm/dmp/pdf/47598.pdf"
        ],
        "landingPage": "https://www.fisheries.noaa.gov/inport/item/47598",
    }


@pytest.fixture
def iso19115_1_transform() -> dict:
    return {
        "@type": "dcat:Dataset",
        "title": "Demographics for US Census Tracts - 2012 (American Community Survey 2008-2012 Derived Summary Tables)",
        "description": "This map service displays data derived from the 2008-2012 American Community Survey (ACS). Values derived from the ACS and used for this map service include: Total Population, Population Density (per square mile), Percent Minority, Percent Below Poverty Level, Percent Age (less than 5, less than 18, and greater than 64), Percent Housing Units Built Before 1950, Percent (population) 25 years and over (with less than a High School Degree and with a High School Degree), Percent Linguistically Isolated Households, Population of American Indians and Alaskan Natives, Population of American Indians and Alaskan Natives Below Poverty Level, and Percent Low Income Population (Less Than 2X Poverty Level). This dataset was produced by the US EPA to support research and online mapping activities related to EnviroAtlas. EnviroAtlas (https://www.epa.gov/enviroatlas) allows the user to interact with a web-based, easy-to-use, mapping application to view and analyze multiple ecosystem services for the contiguous United States.",
        "keyword": [
            "Human",
            "Human",
            "Alabama",
            "Alaska",
            "American Samoa",
            "Arizona",
            "Arkansas",
            "California",
            "Canada",
            "Colorado",
            "Connecticut",
            "Delaware",
            "Florida",
            "Georgia",
            "Hawaii",
            "Idaho",
            "Illinois",
            "Indiana",
            "Iowa",
            "Kansas",
            "Kentucky",
            "Louisiana",
            "Maine",
            "Maryland",
            "Massachusetts",
            "Mexico",
            "Michigan",
            "Minnesota",
            "Mississippi",
            "Missouri",
            "Montana",
            "Nebraska",
            "Nevada",
            "New Hampshire",
            "New Jersey",
            "New Mexico",
            "New York",
            "North Carolina",
            "North Dakota",
            "Ohio",
            "Oklahoma",
            "Oregon",
            "Pennsylvania",
            "Rhode Island",
            "South Carolina",
            "South Dakota",
            "Tennessee",
            "Texas",
            "United States",
            "Utah",
            "Vermont",
            "Virginia",
            "Washington",
            "Washington DC",
            "West Virginia",
            "Wisconsin",
            "Wyoming",
        ],
        "modified": "2017-05-23T00:00:00.000+00:00",
        "publisher": {
            "@type": "org:Organization",
            "name": "U.S. EPA Office of Environmental Information (OEI) - Office of Information Analysis and Access (OIAA)",
        },
        "contactPoint": {
            "@type": "vcard:Contact",
            "fn": "U.S. Environmental Protection Agency, Office of Research and Development-Sustainable and Healthy Communities Research Program, EnviroAtlas",
            "hasEmail": "mailto:enviroatlas@epa.gov",
        },
        "identifier": "{4c6928d8-6ac2-4909-8b3d-a29e2805ce2d}",
        "accessLevel": "non-public",
        "distribution": [
            {
                "@type": "dcat:Distribution",
                "description": "The endpoint of a web service to access the dataset (REST endpoint, WMS GetCapabilities URL, or a SOAP WSDL endpoint).",
                "accessURL": "https://enviroatlas.epa.gov/arcgis/rest/services/Other/ACS_Demographics_by_Tract_2008_2012_EA/MapServer",
                "mediaType": "text/html",
                "title": "API",
            }
        ],
        "license": "https://creativecommons.org/publicdomain/zero/1.0/",
        "rights": "otherRestrictions, PUBLIC",
        "spatial": "-12.68151645,6.65223303,-138.21454852,61.7110157",
        "temporal": "2008-01-01T00:00:00+00:00/2012-01-01T00:00:00+00:00",
        "issued": "2017-05-23T00:00:00.000+00:00",
        "language": [],
    }


@pytest.fixture
def named_location_us():
    return (
        '{"type":"MultiPolygon","coordinates":[[[[-124.733253,24.544245],[-124.733253,49.388611],'
        "[-66.954811,49.388611],[-66.954811,24.544245],[-124.733253,24.544245]]]]}"
    )


@pytest.fixture
def named_location_stoneham():
    return (
        '{"type":"MultiPolygon","coordinates":[[[[-71.1192,42.444],[-71.1192,42.5022],'
        "[-71.0749,42.5022],[-71.0749,42.444],[-71.1192,42.444]]]]}"
    )


@pytest.fixture
def invalid_envelope_geojson():
    return '{"type": "envelope", "coordinates": [[-81.0563, 34.9991], [-80.6033, 35.4024]]}'


@pytest.fixture
def dcatus_keywords():
    return [
        "EARTH         SCIENCE > BIOSPHERE > ECOSYSTEMS > MARINE ECOSYSTEMS > COASTAL",
        "earth science",
        "Waquoit Bay NERR, MA",
        "DOC/NOAA/NOS/OCM > Office of Coastal Management, National Ocean Service, NOAA, U.S. Department of Commerce",
        "NERRS",
    ]


@pytest.fixture
def bad_jsonschema_uri():
    # this is a truncated value present in the wild via dcatus license
    return "<p align='center' style='margin-top: 0px; margin-bottom: 1.55rem"


@pytest.fixture
def runner():
    """
    Fixture to provide a CLI runner for testing command line interfaces w/ click.
    """
    return CliRunner()


@pytest.fixture
def mock_interface():
    """Mock the HarvesterDBInterface for testing."""
    with patch("scripts.orphan_job_clean_up.HarvesterDBInterface") as mock_cls:
        instance = MagicMock()
        mock_cls.return_value = instance
        yield instance


@pytest.fixture
def mock_cf_handler():
    """Fixture to mock CFHandler."""
    with patch("scripts.orphan_job_clean_up.CFHandler") as mock_handler_class:
        mock_handler = Mock()
        mock_handler_class.return_value = mock_handler
        yield mock_handler


@pytest.fixture
def timestamps():
    """Fixture providing various timestamps for testing."""
    now = datetime.now(timezone.utc)
    return {
        "now": now,
        "fresh": (now - timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
        "stale": (now - timedelta(hours=25)).isoformat().replace("+00:00", "Z"),
    }


@pytest.fixture
def sample_running_tasks(timestamps):
    """Fixture providing sample running tasks from CF."""
    return [
        {
            "id": 244,  # sequence_id
            "guid": "cf-task-guid-1",
            "command": "python harvester/harvest.py"
            " 7cd474ba-5437-4d50-b7ec-6114a877510e harvest",
            "state": "RUNNING",
            "updated_at": timestamps["stale"],  # Stale task
            "name": "harvest-job-stale",
        },
        {
            "id": 245,
            "guid": "cf-task-guid-2",
            "command": "python harvester/harvest.py"
            " 12345678-1234-1234-1234-123456789abc harvest",
            "state": "RUNNING",
            "updated_at": timestamps["fresh"],  # Fresh task
            "name": "harvest-job-fresh",
        },
        {
            "id": 246,
            "guid": "cf-task-guid-3",
            "command": "python harvester/harvest.py"
            " abcdef12-3456-7890-abcd-ef1234567890 harvest",
            "state": "RUNNING",
            "updated_at": timestamps["stale"],  # Another stale task
            "name": "harvest-job-stale-2",
        },
    ]


@pytest.fixture
def sample_harvest_jobs():
    """Fixture providing sample harvest job database objects."""
    job1 = Mock()
    job1.id = "7cd474ba-5437-4d50-b7ec-6114a877510e"

    job2 = Mock()
    job2.id = "12345678-1234-1234-1234-123456789abc"

    job3 = Mock()
    job3.id = "abcdef12-3456-7890-abcd-ef1234567890"

    return {
        "7cd474ba-5437-4d50-b7ec-6114a877510e": job1,
        "12345678-1234-1234-1234-123456789abc": job2,
        "abcdef12-3456-7890-abcd-ef1234567890": job3,
    }


@pytest.fixture
def dcatus_non_federal_schema():
    schema = (
        Path(__file__).parents[1] / "schemas" / "dcatus1.1" / "non-federal_dataset.json"
    )
    with open(schema) as f:
        return json.load(f)


@pytest.fixture
def app_with_temp_template(app):
    """
    Provides a flask app with a temporary template directory.
    This version properly updates the Jinja2 loader.
    """
    # Create a temporary directory for templates
    template_dir = tempfile.mkdtemp()

    # Create test templates
    test_template = """
{% block test_block %}
<p>Hello {{ name }}!</p>
<div>User input: {{ user_input }}</div>
{% endblock %}
    """
    template_path = Path(template_dir, "test_template.html")
    with open(template_path, "w") as f:
        f.write(test_template)

    # Store original loader
    original_loader = app.jinja_env.loader

    # Create new FileSystemLoader that includes both original and temp directories
    search_paths = [template_dir]

    # Add original template directories if they exist
    if hasattr(app, "template_folder") and app.template_folder:
        if Path(app.template_folder).is_absolute():
            search_paths.append(app.template_folder)
        else:
            search_paths.append(Path(app.root_path, app.template_folder))

    # Update the loader
    app.jinja_env.loader = FileSystemLoader(search_paths)

    yield app

    # Cleanup
    app.jinja_env.loader = original_loader
    os.unlink(template_path)
    os.rmdir(template_dir)


@pytest.fixture
def mock_progressbar():
    """Create a mock that acts like click.progressbar context manager."""

    def create_progress_mock(records, **kwargs):
        mock = Mock()
        mock.__enter__ = Mock(return_value=records)
        mock.__exit__ = Mock(return_value=None)
        return mock

    return create_progress_mock


@pytest.fixture
def mock_db_interface():
    """Create a mock database interface."""
    interface = Mock()
    interface.db = Mock()
    return interface


@pytest.fixture
def sample_ckan_records():
    """Sample CKAN records for testing."""
    return [
        {
            "id": "7f9118f0-47b3-46fe-aff8-be811822373a",
            "name": "test-record-1",
            "metadata_modified": "2025-06-28T16:55:51.313Z",
            "identifier": "DASHLINK_872",
            "harvest_object_id": "537f6d3b-9256-415c-b5f8-aee31f4da580",
            "harvest_source_title": "nasa-data-json",
        },
        {
            "id": "8f9118f0-47b3-46fe-aff8-be811822373b",
            "name": "test-record-2",
            "metadata_modified": "2025-06-28T17:00:00.000Z",
            "identifier": "DASHLINK_873",
            "harvest_object_id": "537f6d3b-9256-415c-b5f8-aee31f4da581",
            "harvest_source_title": "nasa-data-json",
        },
    ]


@pytest.fixture
def view_count_datasets():
    return [
        {"dataset_slug": "b", "view_count": 5},
        {"dataset_slug": "c", "view_count": 10},
        {"dataset_slug": "d", "view_count": 1},
    ]


@pytest.fixture
def validator_api_url():
    return {
        "schema": "dcatus1.1: non-federal dataset",
        "fetch_method": "url",
        "url": "http://nginx-harvest-source/dcatus/dcatus_no_identifier.json",
    }


@pytest.fixture
def validator_api_json(dcatus_bad_license_uri_json):
    return {
        "schema": "dcatus1.1: non-federal dataset",
        "fetch_method": "paste",
        "json_text": dcatus_bad_license_uri_json,
    }


@pytest.fixture()
def mock_opensearch():
    """
    Fixture for opensearch related tests.
    """
    mock_client = MagicMock()
    mock_client.index_datasets.return_value = (1, 0, [])
    with patch(
        "search.client.OpenSearchClient.from_environment",
        return_value=mock_client,
    ):
        yield mock_client


class DummyOrg:
    def to_dict(self):
        return {"id": "org-1", "name": "Test Org"}


@pytest.fixture()
def sample_dataset():
    return SimpleNamespace(
        id="dataset-1",
        slug="dataset-1",
        type="dataset",
        dcat={
            "title": "Dataset Title",
            "description": "Dataset description",
            "publisher": {"name": "Publisher"},
            "accessLevel": "public",
            "keyword": ["kw-1"],
            "theme": ["theme-1"],
            "identifier": "id-1",
            "spatial": "POINT(1 2)",
            "modified": date(2024, 1, 2),
            "isPartOf": "collection-1",
            "distribution": [
                {"title": "CSV download"},
                {"title": "API endpoint"},
                {"accessURL": "https://example.com/no-title"},
            ],
        },
        last_harvested_date=datetime(2024, 1, 3, 4, 5, 6),
        translated_spatial={"type": "Point", "coordinates": [1, 2]},
        organization=DummyOrg(),
        popularity=7,
        harvest_record_id="hr-1",
        harvest_record=SimpleNamespace(
            source_transform={"title": "Transformed"}, parent_identifier="parent-1"
        ),
    )


class FakeIndices:
    def __init__(self, exists=True):
        self._exists = exists
        self.created = None
        self.refreshed = []

    def exists(self, index):
        return self._exists

    def create(self, index, body):
        self.created = {"index": index, "body": body}
        return {"acknowledged": True}

    def refresh(self, index, request_timeout):
        self.refreshed.append((index, request_timeout))
        return {"result": "refreshed"}


class FakeClient:
    def __init__(self, exists=True):
        self.indices = FakeIndices(exists=exists)
        self.deleted = []

    def delete(self, index, id, ignore, request_timeout):
        self.deleted.append((index, id, ignore, request_timeout))
        return {"result": "deleted"}


@pytest.fixture(scope="session")
def opensearch_client():
    client = OpenSearchClient.from_environment()
    yield client
    client.client.close()


@pytest.fixture
def clean_opensearch_index(opensearch_client):
    def clean():
        client = opensearch_client.client

        try:
            if client.indices.exists(index=INDEX_NAME):
                client.delete_by_query(
                    index=INDEX_NAME,
                    body={"query": {"match_all": {}}},
                    conflicts="proceed",
                    refresh=True,
                    wait_for_completion=True,
                )
                client.indices.refresh(index=INDEX_NAME)
        except NotFoundError:
            pass

    clean()
    yield opensearch_client
    clean()


@pytest.fixture
def opensearch_reader(clean_opensearch_index):
    return OpenSearchReader(clean_opensearch_index)


@pytest.fixture
def opensearch_writer(clean_opensearch_index):
    return OpenSearchWriter(clean_opensearch_index)


@pytest.fixture
def mock_organization():
    """Mock organization for dataset tests."""
    mock_org = Mock()
    mock_org.to_dict.return_value = {
        "id": "org-123",
        "name": "Test Org",
        "slug": "test-org",
    }
    return mock_org


@pytest.fixture
def mock_dataset_with_datetime(mock_organization):
    """Mock dataset with datetime object in DCAT."""
    mock_dataset = Mock()
    mock_dataset.id = "test-id-123"
    mock_dataset.slug = "test-dataset"
    mock_dataset.dcat = {
        "title": "Test Dataset",
        "description": "Test description",
        "modified": datetime(2023, 6, 22, 20, 25, 39, 652070),
        "keyword": ["health", "education"],
        "publisher": {"name": "Test Publisher"},
    }
    mock_dataset.popularity = 100
    mock_dataset.organization = mock_organization
    return mock_dataset


@pytest.fixture
def mock_dataset_with_date(mock_organization):
    """Mock dataset with date object in DCAT."""
    mock_dataset = Mock()
    mock_dataset.id = "test-id-456"
    mock_dataset.slug = "test-dataset-2"
    mock_dataset.dcat = {
        "title": "Test Dataset 2",
        "description": "Test description 2",
        "issued": date(2006, 5, 31),
        "keyword": [],
        "publisher": {"name": "Test Publisher"},
    }
    mock_dataset.popularity = 50
    mock_dataset.organization = mock_organization
    return mock_dataset


@pytest.fixture
def mock_dataset_with_string_dates(mock_organization):
    """Mock dataset with string dates in DCAT."""
    mock_dataset = Mock()
    mock_dataset.id = "test-id-789"
    mock_dataset.slug = "test-dataset-3"
    mock_dataset.dcat = {
        "title": "Test Dataset 3",
        "description": "Test description 3",
        "modified": "2023-06-22T20:25:39.652070",
        "issued": "2006-05-31",
        "keyword": [],
        "publisher": {},
    }
    mock_dataset.popularity = None
    mock_dataset.organization = mock_organization
    return mock_dataset


@pytest.fixture
def mock_dataset_with_spatial(mock_organization):
    """Mock dataset with spatial data and datetime in DCAT."""
    mock_dataset = Mock()
    mock_dataset.id = "test-id-spatial"
    mock_dataset.slug = "test-spatial-dataset"
    mock_dataset.dcat = {
        "title": "Spatial Dataset",
        "description": "Dataset with spatial info",
        "modified": datetime(2023, 1, 15, 10, 30, 0),
        "spatial": "United States",
        "keyword": ["geography", "maps"],
        "publisher": {},
    }
    mock_dataset.popularity = 200
    mock_dataset.organization = mock_organization
    return mock_dataset


def make_dataset_by_dcat(dcat: dict, mock_organization: Mock) -> Mock:
    """Return a minimal mock dataset whose dcat is the supplied dict."""
    dataset = Mock()
    dataset.id = "dist-test-id"
    dataset.slug = "dist-test-dataset"
    dataset.last_harvested_date = Mock()
    dataset.last_harvested_date.isoformat.return_value = "2024-01-01"
    dataset.translated_spatial = None
    dataset.harvest_record_id = "harvest-rec-id"
    dataset.harvest_record = None
    dataset.popularity = 0
    dataset.organization = mock_organization
    dataset.dcat = dcat
    return dataset


def create_record_for_dataset(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
    identifier="dataset-popularity-record",
):
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    job_data_dcatus["harvest_source_id"] = source_data_dcatus["id"]
    interface.add_harvest_job(job_data_dcatus)
    return interface.add_harvest_record(
        {
            "identifier": identifier,
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_source_id": source_data_dcatus["id"],
            "status": "success",
            "action": "create",
            "source_raw": "{}",
        }
    )


def dataset_payload(
    slug,
    record,
    organization_data,
    source_data_dcatus,
    translated_spatial=None,
):
    source_id = (
        source_data_dcatus.get("id")
        if isinstance(source_data_dcatus, dict)
        else source_data_dcatus.id
    )
    payload = {
        "slug": slug,
        "dcat": {"title": slug},
        "organization_id": organization_data["id"],
        "harvest_source_id": source_id,
        "harvest_record_id": record.id,
        "last_harvested_date": datetime.now(timezone.utc),
    }

    if translated_spatial is not None:
        payload["translated_spatial"] = translated_spatial

    return payload


@pytest.fixture
def archivable_source(
    interface, organization_data, source_data_dcatus, job_data_dcatus
):
    """A cleared source: one finished harvest job and one finished clear job,
    whose record was created then deleted, with linked and unlinked errors."""
    interface.add_organization(organization_data)
    source = interface.add_harvest_source(source_data_dcatus)
    harvest_job = interface.add_harvest_job({**job_data_dcatus, "status": "complete"})
    clear_job = interface.add_harvest_job(
        {
            "harvest_source_id": source.id,
            "status": "complete",
            "job_type": "clear",
            "records_deleted": 1,
        }
    )
    created = interface.add_harvest_record(
        {
            "harvest_job_id": harvest_job.id,
            "harvest_source_id": source.id,
            "identifier": "archived-record",
            "source_raw": '{"title": "archived"}',
            "action": "create",
            "status": "success",
            "date_created": datetime(2026, 1, 1),
        }
    )
    interface.add_harvest_record(
        {
            "harvest_job_id": clear_job.id,
            "harvest_source_id": source.id,
            "identifier": "archived-record",
            "action": "delete",
            "status": "success",
            "date_created": datetime(2026, 1, 2),
        }
    )
    for record_id in (created.id, None):
        interface.add_harvest_record_error(
            {
                "harvest_job_id": harvest_job.id,
                "harvest_record_id": record_id,
                "message": "record is invalid",
                "type": "ValidationException",
            }
        )
    return source


def record_rows_for_source(interface, source_id):
    source_job_ids = select(HarvestJob.id).where(
        HarvestJob.harvest_source_id == source_id
    )
    return {
        "records": interface.db.query(HarvestRecord)
        .filter_by(harvest_source_id=source_id)
        .count(),
        "record_errors": interface.db.query(HarvestRecordError)
        .filter(HarvestRecordError.harvest_job_id.in_(source_job_ids))
        .count(),
        "current_issues": interface.db.query(HarvestRecordCurrentIssue)
        .filter_by(harvest_source_id=source_id)
        .count(),
    }


@pytest.fixture()
def slug_protection_dataset(
    interface,
    organization_data,
    source_data_dcatus,
    job_data_dcatus,
):
    """
    Complete dataset with existing slug.
    """
    interface.add_organization(organization_data)
    interface.add_harvest_source(source_data_dcatus)
    job_data_dcatus["harvest_source_id"] = source_data_dcatus["id"]
    interface.add_harvest_job(job_data_dcatus)
    record = interface.add_harvest_record(
        {
            "identifier": "slug-protection-reindex",
            "harvest_job_id": job_data_dcatus["id"],
            "harvest_source_id": source_data_dcatus["id"],
            "status": "success",
            "action": "create",
            "source_raw": "{}",
        }
    )
    dataset = interface.insert_dataset(
        {
            "slug": "original-slug",
            "dcat": {"title": "original-slug"},
            "organization_id": organization_data["id"],
            "harvest_source_id": source_data_dcatus["id"],
            "harvest_record_id": record.id,
            "last_harvested_date": datetime.now(timezone.utc),
        }
    )
    return dataset


@pytest.fixture
def dcatus_3_catalog_missing_identifier():
    return json.dumps(
        {
            "@type": "Catalog",
            "title": "Catalog With Invalid Homepage",
            "description": "This catalog has homepage as a string URL instead of a Document object.",
            "dataset": [
                {
                    "@type": "Dataset",
                    "title": "Example Dataset",
                    "description": "A valid dataset.",
                    "contactPoint": {
                        "fn": "Support",
                        "hasEmail": "mailto:support@example.gov",
                    },
                    "publisher": {"name": "Example Org"},
                }
            ],
        }
    )
