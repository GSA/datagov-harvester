import json
import logging
import os
import re
import sys
import threading
import time
import weakref
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import partial
from typing import List

import requests
from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import ValidationError
from requests.exceptions import HTTPError, Timeout
from sqlalchemy.exc import IntegrityError

sys.path.insert(1, "/".join(os.path.realpath(__file__).split("/")[0:-2]))


from database.models import HarvestSource as HarvestSourceORM
from dcatus_validation.catalog import (
    DCATUS3_NON_DATASET_RECORD_TYPES,
    IDENTIFIER_REQUIRED_RECORD_TYPES,
    RECORD_TYPES_WITHOUT_DATASET_ROW,
    RESOLVED_IDENTIFIER_KEY,
    describe_identifier_error,
    find_indexes_for_duplicates,
    munge_title_to_name,
    normalize_dataset_identifier,
    record_identifier,
    split_dcatus3_catalog,
)
from dcatus_validation.catalog_issues import (
    VALIDATION_ERROR_TYPE,
    duplicate_identifier_message,
    spatial_transformation_message,
)
from dcatus_validation.content_warnings import DcatWarning, detect_dcat_warnings
from dcatus_validation.fetch import USER_AGENT
from dcatus_validation.messages import (
    assemble_validation_errors,
    open_json,
)
from dcatus_validation.schema_paths import (
    DCATUS1_1_DIR,
    DCATUS3_DATASET_SCHEMA,
)
from dcatus_validation.spatial import munge_spatial, translate_spatial_to_geojson
from dcatus_validation.validate import record_validator

# ruff: noqa: E402
from harvester import CATALOG_BASE_URL, SMTP_CONFIG, HarvesterDBInterface, db_interface
from harvester.exceptions import (
    ArchiveJobException,
    ClearJobException,
    CompareException,
    DuplicateIdentifierException,
    EmptyFieldNameException,
    ExternalRecordToClass,
    ExtractExternalException,
    ExtractInternalException,
    NoIdentifierException,
    SendNotificationException,
    SpatialTransformationException,
    TransformationException,
    log_non_critical_error,
)
from harvester.lib.harvest_reporter import HarvestReporter
from harvester.lib.load_manager import LoadManager
from harvester.lib.task_handler import create_task_handler
from harvester.utils.catalog_stream import CatalogFile, download_json_to_file
from harvester.utils.env_utils import with_environment_prefix
from harvester.utils.general_utils import (
    DT_PLACEHOLDER,
    add_uuid_to_package_name,
    build_report_email_section,
    dataset_to_hash,
    download_file,
    format_recipient_list,
    get_datetime,
    group_record_error_fields,
    make_record_mapping,
    prepare_distributions,
    prepare_transform_msg,
    send_email_to_recipients,
    sort_dataset,
    strip_dcatus3_catalog_objects,
    traverse_waf,
)
from harvester.utils.harvest_job_email import (
    UNSUBSCRIBE_FORM_URL,
    reharvest_link_guidance,
    render_harvest_job_email_html,
    unsubscribe_guidance,
)
from harvester.utils.notification_frequency import notification_frequency_notice
from harvester.utils.reharvest_links import create_reharvest_url

# logging data
logger = logging.getLogger("harvest_runner")

RECORD_COUNT_BATCH_SIZE = 100
RECORD_COUNT_FLUSH_SECONDS = 2
OPENSEARCH_BATCH_SIZE = 100
# while records run, queued search documents are sent at least this often
OPENSEARCH_FLUSH_SECONDS = 2
GEO_CACHE_SIZE = 1024
# stays well under the SQLAlchemy pool (5 + 10 overflow); more than ~6 workers
# gained nothing locally because the runner becomes CPU-bound
MAX_RECORD_WORKERS = 8
# a citation title in an ISO 19115 document, read before MDTranslator runs
ISO_TITLE_PATTERN = re.compile(
    r"<gmd:title>\s*<gco:CharacterString>([^<]*)</gco:CharacterString>"
)


class HarvestStopped(BaseException):
    """Raised between records once a stop was requested (SIGTERM), so the job
    unwinds at a safe point and its final writes run on a clean session. A
    BaseException so per-record `except Exception` handlers don't swallow it.
    """


_stop_requested = threading.Event()


def _records_until_stopped(records):
    """Yield records, checking for a stop before pulling each one so no
    record is started (or its compare row written) after a stop."""
    records = iter(records)
    while True:
        if _stop_requested.is_set():
            raise HarvestStopped()
        try:
            record = next(records)
        except StopIteration:
            return
        yield record


def record_worker_count() -> int:
    """HARVEST_RECORD_WORKERS as an int in 1..MAX_RECORD_WORKERS; a bad value
    falls back to 1 rather than failing the job."""
    value = os.getenv("HARVEST_RECORD_WORKERS", "1")
    try:
        workers = int(value)
    except ValueError:
        logger.warning("Ignoring HARVEST_RECORD_WORKERS=%r; using 1", value)
        return 1
    return min(max(workers, 1), MAX_RECORD_WORKERS)


# Harvest source schema_type -> the public validator's schema name, so
# validator_for returns the same cached validators (record_validator).
VALIDATOR_SCHEMA_NAMES = {
    "dcatus1.1: federal": "dcatus1.1: federal dataset",
    "dcatus1.1: non-federal": "dcatus1.1: non-federal dataset",
    "dcatus3.0": "dcatus3.0 catalog",
}

# harvest worker count
harvest_worker_sync_count = int(os.getenv("HARVEST_WORKER_SYNC_COUNT", 1))


def _remove_file(path: str) -> None:
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


@dataclass
class HarvestSource:
    """Class for Harvest Sources"""

    _job_id: str
    _job_type: str = "harvest"

    _source_attrs: dict = field(
        default_factory=lambda: [
            "name",
            "url",
            "organization_id",
            "schema_type",
            "source_type",
            "collection_parent_url",
            "id",  # db guuid
            "notification_emails",
            "notification_frequency",
            "send_report_email",
        ],
        repr=False,
    )
    _records: list = field(default_factory=lambda: [], repr=False)
    _dataset_schema: dict = field(default_factory=lambda: {}, repr=False)
    _no_harvest_resp: bool = False
    _clear_complete: bool = True

    external_records: dict = field(default_factory=lambda: {}, repr=False)
    # DCAT-US 3.0 record types other than "dataset" (data_service,
    # catalog_record, ...), keyed by record_type. Always empty for other
    # schema types. See DCATUS3_NON_DATASET_RECORD_TYPES for the catalog
    # field and identifier field backing each record_type.
    external_records_by_type: dict = field(default_factory=lambda: {}, repr=False)
    # keyed by (identifier, record_type), not identifier alone, so a Dataset
    # and a DataService sharing an identifier don't collide.
    internal_records: dict = field(default_factory=lambda: {}, repr=False)

    deletions: set = field(default_factory=lambda: set(), repr=False)
    # Set for DCAT-US document sources: external_records then hold stubs
    # (see harvester/utils/catalog_stream.py) backed by this downloaded file.
    _catalog: CatalogFile | None = field(default=None, init=False, repr=False)
    _catalog_cleanup: object = field(default=None, init=False, repr=False)
    _opensearch: object = field(default=None, init=False, repr=False)
    _opensearch_initialized: bool = field(default=False, init=False, repr=False)
    _pending_count: int = field(default=0, init=False, repr=False)
    _opensearch_documents: list = field(default_factory=list, init=False, repr=False)
    _opensearch_needs_refresh: bool = field(default=False, init=False, repr=False)
    _geo_cache: dict = field(default_factory=dict, init=False, repr=False)
    # guard state that record workers share (see harvest_records)
    _counts_lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False, compare=False
    )
    _opensearch_lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False, compare=False
    )
    _pending_count_since: float | None = field(default=None, init=False, repr=False)

    def __post_init__(self) -> None:
        self._db_interface: HarvesterDBInterface = db_interface
        self.get_source_info_from_job_id(self.job_id)

        if self.schema_type == "dcatus1.1: federal":
            self.schema_file = DCATUS1_1_DIR / "federal_dataset.json"
        elif self.schema_type in ["dcatus1.1: non-federal"]:
            self.schema_file = DCATUS1_1_DIR / "non-federal_dataset.json"
        elif self.schema_type == "dcatus3.0":
            # dcatus3.0 has a single dataset schema (no federal/non-federal split).
            # A 3.0 dataset identifier may be a string or an object; object
            # identifiers must provide @id.
            self.schema_file = DCATUS3_DATASET_SCHEMA
        elif self.schema_type.startswith("iso19115"):
            self.schema_file = DCATUS1_1_DIR / "iso-non-federal_dataset.json"
        else:
            # this can't happen because we apply an enum in our model but just in case.
            logger.error(
                f"unacceptable schema type: {self.schema_type}. exiting harvest."
            )
            self.finish_job_with_status("error")
            raise Exception

        self.dataset_schema = open_json(self.schema_file)
        if self.schema_type in VALIDATOR_SCHEMA_NAMES:
            # validate one record at a time against the schema matching its
            # record_type, with the same validators the public validator uses.
            record_types = ["dataset"]
            if self.schema_type == "dcatus3.0":
                record_types += list(DCATUS3_NON_DATASET_RECORD_TYPES)
            schema_name = VALIDATOR_SCHEMA_NAMES[self.schema_type]
            self._validators = {
                record_type: record_validator(schema_name, record_type)
                for record_type in record_types
            }
        else:
            self._validators = {
                "dataset": Draft202012Validator(
                    self.dataset_schema, format_checker=FormatChecker()
                )
            }
        self._reporter = HarvestReporter()

    @property
    def job_id(self) -> str:
        return self._job_id

    @property
    def job_type(self) -> str:
        return self._job_type

    @property
    def db_interface(self) -> HarvesterDBInterface:
        return self._db_interface

    def validator_for(self, record_type: str):
        """Return the schema validator for [record_type].

        Non-dcatus3.0 sources only have a "dataset" validator, since they
        have no concept of other DCAT-US 3.0 record types. Raises rather
        than silently falling back to the dataset validator for an unknown
        record_type -- that fallback previously masked a missing
        data_series validator entry by validating DatasetSeries objects
        against the Dataset schema instead.
        """
        try:
            return self._validators[record_type]
        except KeyError:
            raise ValueError(f"no validator registered for record_type '{record_type}'")

    @property
    def records(self):
        return self._records

    @records.setter
    def records(self, value) -> None:
        self._records = value

    @property
    def reporter(self):
        return self._reporter

    @property
    def opensearch(self):
        if self._opensearch_initialized:
            return self._opensearch

        self._opensearch_initialized = True
        opensearch_host = os.getenv("OPENSEARCH_HOST")
        if not opensearch_host:
            self._opensearch = None
            return None

        try:
            from search.client import OpenSearchClient
            from search.writer import OpenSearchWriter

            client = OpenSearchClient.from_environment()
            writer = OpenSearchWriter(client)

            self._opensearch = writer
        except Exception as e:
            logger.exception("Failed to initialize OpenSearch client: %s", e)
            self._opensearch = None

        return self._opensearch

    @property
    def source_attrs(self) -> List:
        return self._source_attrs

    @property
    def dataset_schema(self) -> dict:
        return self._dataset_schema

    @dataset_schema.setter
    def dataset_schema(self, value) -> None:
        if not isinstance(value, dict):
            raise ValueError("dataset schema must be a dict")
        self._dataset_schema = value

    @property
    def no_harvest_resp(self) -> bool:
        return self._no_harvest_resp

    @no_harvest_resp.setter
    def no_harvest_resp(self, value) -> None:
        if not isinstance(value, bool):
            raise ValueError("No harvest response field must be a boolean")
        self._no_harvest_resp = value

    @property
    def clear_complete(self) -> bool:
        return self._clear_complete

    @clear_complete.setter
    def clear_complete(self, value) -> None:
        if not isinstance(value, bool):
            raise ValueError("Clear complete must be a boolean")
        self._clear_complete = value

    def get_source_info_from_job_id(self, job_id: str) -> None:
        # TODO: validate values here?
        try:
            source_data = self.db_interface.get_harvest_source_by_jobid(job_id)
            for attr in self.source_attrs:
                setattr(self, attr, getattr(source_data, attr))
        except Exception as e:
            raise ExtractInternalException(
                f"failed to extract source info from {job_id}. exiting :: {repr(e)}",
                self.job_id,
            )

    def update_job_record_count_by_action(self, action: str):
        """Update the reporter and persist counts in batches.

        A job row write per record update was a large share of harvest time,
        so counts are written every RECORD_COUNT_BATCH_SIZE updates or
        RECORD_COUNT_FLUSH_SECONDS, which keeps progress visible during long
        runs.

        record actions are:
            create
            update
            delete
            None (unchanged)
            errored
            validated
            warned
        """
        with self._counts_lock:
            self.reporter.update(action)
            if self._pending_count_since is None:
                self._pending_count_since = time.monotonic()
            self._pending_count += 1
            if (
                self._pending_count < RECORD_COUNT_BATCH_SIZE
                and time.monotonic() - self._pending_count_since
                < RECORD_COUNT_FLUSH_SECONDS
            ):
                return

            self._persist_job_record_counts()

    def _persist_job_record_counts(self) -> None:
        """persist the current counts to the database and reset the pending count."""
        self.db_interface.update_harvest_job(self.job_id, self.reporter.report())
        self._pending_count = 0
        self._pending_count_since = None

    def flush_pending_counts(self) -> None:
        """Persist the last partial batch when record processing ends."""
        with self._counts_lock:
            if self._pending_count:
                self._persist_job_record_counts()

    def geo_from_string(self, location_name, literal=False):
        """db_interface.get_geo_from_string, cached for the job: records
        repeat the same place names and the locations table doesn't change
        during a harvest. Failed lookups aren't cached."""
        key = (location_name, literal)
        if key in self._geo_cache:
            return self._geo_cache[key]
        try:
            location = self.db_interface.query_geo_from_string(location_name, literal)
        except Exception as e:
            logger.error(
                'Error querying "{}" locations table {}'.format(location_name, e)
            )
            return None
        if len(self._geo_cache) < GEO_CACHE_SIZE:
            self._geo_cache[key] = location
        return location

    def queue_opensearch_document(self, document: dict) -> None:
        """Queue a document for the next bulk index, sending once
        OPENSEARCH_BATCH_SIZE are queued. While records run, a background
        thread also sends whatever is queued every OPENSEARCH_FLUSH_SECONDS
        (see _start_opensearch_flusher): a record is already committed as
        successful when its document is queued, and a later harvest won't
        re-index an unchanged record, so this keeps what a killed task can
        lose small."""
        with self._opensearch_lock:
            self._opensearch_documents.append(document)
            if len(self._opensearch_documents) < OPENSEARCH_BATCH_SIZE:
                return
            documents, self._opensearch_documents = self._opensearch_documents, []
        self._index_opensearch_documents(documents)

    def flush_opensearch_documents(self) -> None:
        with self._opensearch_lock:
            documents, self._opensearch_documents = self._opensearch_documents, []
        self._index_opensearch_documents(documents)

    def _index_opensearch_documents(self, documents: list) -> None:
        """Bulk index documents without refreshing the index; a refresh per
        document was a large share of harvest time."""
        if not documents or self.opensearch is None:
            return
        self.note_opensearch_change()
        try:
            succeeded, failed, errors = self.opensearch.index_documents(
                documents, refresh_after=False
            )
        except Exception as e:
            if len(documents) > 1:
                # retry in halves so one bad document or a request that's too
                # large costs only itself, not the whole batch
                middle = len(documents) // 2
                logger.warning(
                    "OpenSearch indexing error for %s datasets, retrying in "
                    "smaller batches: %s",
                    len(documents),
                    e,
                )
                self._index_opensearch_documents(documents[:middle])
                self._index_opensearch_documents(documents[middle:])
                return
            logger.exception("OpenSearch indexing error for 1 dataset: %s", e)
            return
        if failed:
            logger.error(
                "OpenSearch indexing failed for %s of %s datasets: %s",
                failed,
                len(documents),
                errors,
            )
        else:
            logger.info("Indexed %s datasets in OpenSearch", succeeded)

    def note_opensearch_change(self) -> None:
        """Mark the index as changed so finish_opensearch_writes refreshes it."""
        self._opensearch_needs_refresh = True

    def finish_opensearch_writes(self) -> None:
        """Send any queued documents and refresh once so this job's writes
        are searchable."""
        self.flush_opensearch_documents()
        if not self._opensearch_needs_refresh or self.opensearch is None:
            return
        self._opensearch_needs_refresh = False
        try:
            self.opensearch.refresh()
        except Exception as e:
            logger.exception("OpenSearch refresh error: %s", e)

    def get_source_orm(self) -> HarvestSourceORM:
        """Get the harvest source object from the database."""
        return self.db_interface.get_harvest_source_by_jobid(self.job_id)

    def store_records_as_internal(self, records: List[dict]) -> None:
        """
        converts the list of db records into Record instances and stores them
        in self.internal_records

        records: iterable of internal db harvest record dicts
        """
        for record in records:
            record_type = record["record_type"]
            self.internal_records[(record["identifier"], record_type)] = Record(
                self,
                record["identifier"],
                None,  # source raw
                record["source_hash"],
                _ckan_id=record["ckan_id"],
                _dataset_slug=record.get("dataset_slug"),
                _date_finished=record["date_finished"],
                _parent_identifier=record.get("parent_identifier"),
                _record_type=record_type,
            )

    def write_duplicate_to_db(self, identifier: str, record_type: str) -> None:
        """
        duplicates are identified by index prior to function call so every input to this
        function is a duplicate. given the duplicate identifier write to the db as a
        duplicate identifier record error.

        identifier: identifier of the record ("identifier" in datajson or full xml path in waf)
        """
        # Create a minimal harvest_record for error tracking purposes only
        record_data = {
            "harvest_job_id": self.job_id,
            "harvest_source_id": self.id,
            "identifier": identifier,
            "status": "error",
            "record_type": record_type,
        }

        # Insert the record so it can be referenced in the error table
        new_record = self.db_interface.add_harvest_record(record_data)
        harvest_record_id = new_record.id if new_record else None

        raise DuplicateIdentifierException(
            f"{duplicate_identifier_message(identifier)} for source: {self.name}",
            self.job_id,
            harvest_record_id,
        )

    def _filter_duplicate_identifiers_from(
        self, records: list, record_type: str, identifier_field: str = "identifier"
    ) -> None:
        """
        removes records with a duplicate identifier from [records] in place,
        recording a duplicate-identifier record error for each one removed.

        shared helper behind filter_duplicate_identifiers so each record_type
        is deduplicated independently, tagged with the right record_type.
        """
        indices = find_indexes_for_duplicates(records, identifier_field)
        for idx in indices:
            try:
                identifier = record_identifier(records[idx], identifier_field)
                self.write_duplicate_to_db(identifier, record_type)
            except DuplicateIdentifierException:
                del records[idx]
                self.update_job_record_count_by_action("errored")

    def filter_duplicate_identifiers(self) -> None:
        """
        this function identifies duplicates in the harvest source via the
        record's identifier, checking every record_type independently. it
        adds a record error about the duplicate to the db and removes the
        duplicate from processing.
        """
        # Duplicates are re-detected from scratch each run, so this run's
        # are the only ones that stay outstanding.
        self.db_interface.clear_current_issues_by_type(
            self.id, DuplicateIdentifierException.__name__
        )
        self._filter_duplicate_identifiers_from(self.external_records, "dataset")
        for record_type, config in DCATUS3_NON_DATASET_RECORD_TYPES.items():
            self._filter_duplicate_identifiers_from(
                self.external_records_by_type.get(record_type, []),
                record_type,
                config["identifier_field"],
            )

    def filter_waf_files_by_datetime(self) -> None:
        """
        retains waf files which need to be created or updated whereby the update
        is determined via the modified_date found on the waf web page. if the file date
        at the source is more recent than what we have then we want to add it for processing.

        the number of datasets filtered by datetime is added to the unchanged count of the job

        this function is only called when the harvest source type is "waf" so
        self.external_records would be a list of dictionaries like...
        [ { "identifier": "a.xml", "modified_date": datetime_obj}, ... ]
        """
        records = []
        for data in self.external_records:
            identifier = data["identifier"]
            internal_record = self.internal_records.get((identifier, "dataset"), None)
            if internal_record is not None:
                # date_finished should never be None since we
                # only grab successful internal records which are datetime stamped
                if data["modified_date"] > internal_record.date_finished:
                    records.append(data)  # update
            else:
                records.append(data)  # create

        # update unchanged to include filtered waf docs
        for _ in range(len(self.external_records) - len(records)):
            self.reporter.update(None)

        self.db_interface.update_harvest_job(self.job_id, self.reporter.report())

        self.external_records = records

    def _filter_records_with_no_identifier(
        self, records: list, record_type: str, identifier_field: str = "identifier"
    ) -> list:
        """
        identifies and removes records without a harvestable identifier from
        [records] and logs the error in the db as a record-level error.

        string identifiers are used as-is. object identifiers must provide @id.
        """

        filtered_records = []

        for record in records:
            error_identifier = None
            try:
                identifier = record.get(identifier_field)
                if normalize_dataset_identifier(identifier) is None:
                    # use something identifiable to the dataset otherwise label it accordingly
                    id_substitute = (
                        record.get("title")
                        or record.get("description")
                        or "no-identifier"
                    )
                    record_data = {
                        "harvest_job_id": self.job_id,
                        "harvest_source_id": self.id,
                        "identifier": id_substitute,
                        "status": "error",
                        "record_type": record_type,
                    }
                    new_record = self.db_interface.add_harvest_record(record_data)
                    error_identifier = (
                        new_record.identifier if new_record else id_substitute
                    )
                    harvest_record_id = new_record.id if new_record else None

                    raise NoIdentifierException(
                        f"{self.name} {error_identifier} "
                        f"{describe_identifier_error(identifier, identifier_field)}",
                        self.job_id,
                        harvest_record_id,
                    )
                else:
                    filtered_records.append(record)

            except NoIdentifierException:
                self.update_job_record_count_by_action("errored")
                continue

        return filtered_records

    def filter_datasets_with_no_identifier(self) -> None:
        """
        identifies and removes datasets without a harvestable identifier from
        self.external_records, and CatalogRecords without one from
        self.external_records_by_type, logging each as a record-level error.

        DataService and DatasetSeries are backfilled instead (see
        acquire_minimum_external_data), not filtered here, since both are
        always resolvable from the object's title.

        string identifiers are used as-is. object identifiers must provide @id.
        """
        self.external_records = self._filter_records_with_no_identifier(
            self.external_records, "dataset"
        )
        for record_type in IDENTIFIER_REQUIRED_RECORD_TYPES - {"dataset"}:
            self.external_records_by_type[record_type] = (
                self._filter_records_with_no_identifier(
                    self.external_records_by_type.get(record_type, []),
                    record_type,
                    DCATUS3_NON_DATASET_RECORD_TYPES[record_type]["identifier_field"],
                )
            )

    def determine_internal_deletions(self) -> None:
        """
        determines which records in the harvester db needed to be deleted based on
        the identifiers of the records. if the db has the record and the harvest source
        doesn't that means the record needs to be deleted.

        keys are (identifier, record_type) tuples so records of different
        types sharing an identifier are compared independently.
        """
        external_ids = {
            (normalize_dataset_identifier(record.get("identifier")), "dataset")
            for record in self.external_records
        }
        for record_type, config in DCATUS3_NON_DATASET_RECORD_TYPES.items():
            external_ids |= {
                (record_identifier(record, config["identifier_field"]), record_type)
                for record in self.external_records_by_type.get(record_type, [])
            }
        internal_ids = set(self.internal_records.keys())
        self.deletions = internal_ids - external_ids
        # Deletions only cover records that last harvested successfully, so
        # clear issues for any other record the source dropped.
        cleared = self.db_interface.clear_current_issues_missing_from_source(
            self.id, external_ids, self.job_id
        )
        if cleared:
            logger.info(
                "cleared outstanding issues for %s records no longer in the source",
                cleared,
            )

    def iter_internal_records_to_be_deleted(self) -> any:
        """
        given a list of records to delete grab the internal Record instance, update
        the instance action to "delete", write that data to the db and yield it for
        processing.
        """
        for identifier in self.deletions:
            internal_record = self.internal_records[identifier]
            internal_record.action = "delete"
            internal_record.write_compare_to_db()
            yield internal_record

    def external_records_to_process(self) -> any:
        """
        this function prepares the external record for ETVL processing by converting
        each record into a Record instance by providing the associated harvest source,
        the record identifier, and record itself, and the hash of the record.

        at the start of the loop the record is either an xml url string (waf) or a
        json/dict object (datajson). in the case for waf this function downloads
        the file. in the case for datajson the dict is recursively sorted
        to ensure accurate hashes across harvests.

        this function yields 1 record at a time to minimize memory usage of large waf sources.
        it yields 1 record regardless of the source type (e.g. datajson or waf), yielding
        Dataset records before any non-dataset (DataService, CatalogRecord,
        ...) records.
        """
        for record in self._drain_external_records(self.external_records):
            try:
                parent_identifier = None
                if self.source_type == "waf":
                    record["content"] = download_file(record["identifier"], ".xml")
                    dataset = record["content"]

                elif self.source_type == "waf-collection":
                    record["content"] = download_file(record["identifier"], ".xml")
                    dataset = record["content"]
                    # the collection root has no parent of its own
                    if record["identifier"] != self.collection_parent_url:
                        parent_identifier = self.collection_parent_url

                elif self.source_type == "document":
                    if self.schema_type.startswith("dcatus"):
                        # dcatus3.0 series/service members carry
                        # "parent_identifier"; dcatus1.1 uses "isPartOf"
                        parent_identifier = record.pop(
                            "parent_identifier", None
                        ) or normalize_dataset_identifier(record.get("isPartOf"))
                        dataset = json.dumps(sort_dataset(record))
                    elif self.schema_type.startswith("iso19115"):
                        # single document ISO
                        record["content"] = download_file(record["identifier"], ".xml")
                        dataset = record["content"]

                dataset_hash = dataset_to_hash(dataset)
                identifier = normalize_dataset_identifier(record.get("identifier"))

                yield Record(
                    self,
                    identifier,
                    dataset,
                    dataset_hash,
                    _parent_identifier=parent_identifier,
                )
            except Exception as e:
                self.update_job_record_count_by_action("errored")

                # "record"s in self.external_records are standardized as dicts at this point
                record_id = normalize_dataset_identifier(record.get("identifier"))

                ExternalRecordToClass(
                    f"{self.name} {record_id} failed to prepare record for harvest :: {repr(e)}",
                    self.job_id,
                    None,  # there is no record id to associate
                )

        for record_type, config in DCATUS3_NON_DATASET_RECORD_TYPES.items():
            records = self.external_records_by_type.get(record_type, [])
            identifier_field = config["identifier_field"]
            for record in self._drain_external_records(records):
                try:
                    resolved_identifier = record.pop(RESOLVED_IDENTIFIER_KEY, None)
                    serialized = json.dumps(sort_dataset(record))
                    record_hash = dataset_to_hash(serialized)
                    identifier = resolved_identifier or normalize_dataset_identifier(
                        record.get(identifier_field)
                    )

                    yield Record(
                        self,
                        identifier,
                        serialized,
                        record_hash,
                        _record_type=record_type,
                    )
                except Exception as e:
                    self.update_job_record_count_by_action("errored")

                    record_id = normalize_dataset_identifier(
                        record.get(identifier_field)
                    )

                    ExternalRecordToClass(
                        f"{self.name} {record_id} failed to prepare record for harvest :: {repr(e)}",
                        self.job_id,
                        None,  # there is no record id to associate
                    )

    def _drain_external_records(self, records: list):
        """yield each record in [records], emptying the list as it goes. stubs
        backed by a downloaded catalog are rebuilt into full records from the
        file, in document order."""
        if self._catalog is not None:
            try:
                yield from self._catalog.records(records)
            except Exception as e:
                # a bad read here can't be pinned to one record, so the
                # rest of the file is unusable
                raise ExtractExternalException(
                    f"{self.name} {self.url} failed reading the downloaded catalog :: {repr(e)}",
                    self.job_id,
                )
            return
        records.reverse()
        while records:
            yield records.pop()

    def _index_downloaded_catalog(self) -> dict:
        """download the catalog to a temp file and return it with each
        harvested object replaced by a stub."""
        path, encoding = download_json_to_file(self.url)
        self._catalog = CatalogFile(path, encoding, self.schema_type == "dcatus3.0")
        self._catalog_cleanup = weakref.finalize(self, _remove_file, path)
        return self._catalog.index()

    def remove_downloaded_catalog(self) -> None:
        if self._catalog_cleanup is not None:
            self._catalog_cleanup()
        self._catalog = None
        self._catalog_cleanup = None

    def acquire_minimum_external_data(self) -> list:
        """
        this function either downloads the datajson file or gathers all the waf files
        to be downloaded later. self.external_records is a list of dicts. for waf,
        the dict has a similar "schema" to dcatus for standardization across this app.

        "minimum" means the least we need to move forward with
        harvesting. if the minimum can't be met then we throw a critical exception.
        """
        logger.info("retrieving external records.")
        try:
            if self.source_type == "document":
                if self.schema_type.startswith("dcatus"):
                    catalog = self._index_downloaded_catalog()

                    if self.schema_type == "dcatus3.0":
                        (
                            self.external_records,
                            self.external_records_by_type,
                        ) = split_dcatus3_catalog(catalog)
                        self.db_interface.update_harvest_job(
                            self.job_id,
                            {"dcatus_catalog": strip_dcatus3_catalog_objects(catalog)},
                        )
                    else:
                        self.external_records = catalog["dataset"]
                elif self.schema_type.startswith("iso19115"):
                    # mimic the output of traverse_waf with a single file
                    self.external_records = [{"identifier": self.url}]
                else:
                    raise ValueError(f"Schema type {self.schema_type} is not supported")

            elif self.source_type == "waf":
                self.external_records = traverse_waf(self.url)

            elif self.source_type == "waf-collection":
                # First element is just like a single document waf, but we
                # don't have a datetime for it, so use the ancient placeholder
                self.external_records = [
                    {
                        "identifier": self.collection_parent_url,
                        "modified_date": DT_PLACEHOLDER,
                    }
                ]
                self.external_records += traverse_waf(self.url)

        except Exception as e:
            # ruff: noqa: E501
            raise ExtractExternalException(
                f"{self.name} {self.url} failed to extract harvest source. exiting :: {repr(e)}",
                self.job_id,
            )

    def acquire_data_sources(self) -> None:
        """
        retrieves external (harvest source) and internal (harvester db) data sources
        """
        self.acquire_minimum_internal_data()

        if self.job_type == "clear":
            self.external_records = []
            self.external_records_by_type = {}
        else:
            self.acquire_minimum_external_data()

    def acquire_minimum_internal_data(self) -> None:
        """
        this function retrieves the latest set of records for the given harvest source
        and converts them into Record instances. these records don't contain the original
        raw source because the app doesn't need it and by excluding it the app uses
        less memory.
        """
        logger.info("retrieving and preparing internal records.")
        try:
            records = self.db_interface.iter_latest_harvest_records_by_source(self.id)
            self.store_records_as_internal(records)
        except Exception as e:
            # ruff: noqa: E501
            raise ExtractInternalException(
                f"{self.name} {self.url} failed to extract internal records. exiting :: {repr(e)}",
                self.job_id,
            )

    def run_full_harvest(self) -> None:
        try:
            self.acquire_data_sources()

            self.filter_datasets_with_no_identifier()

            self.determine_internal_deletions()
            internal_records_to_delete = self.iter_internal_records_to_be_deleted()

            if (
                self.source_type in ["waf", "waf-collection"]
                and self.job_type != "force_harvest"
            ):
                self.filter_waf_files_by_datetime()

            self.filter_duplicate_identifiers()

            external_records_to_process = self.external_records_to_process()

            # amount of work to be done. Some filters record errors/ignored records
            # before this point, so include work already counted by the reporter.
            self.reporter.total = (
                self.reporter.processed_count
                + len(self.deletions)
                + len(self.external_records)
                + sum(
                    len(records) for records in self.external_records_by_type.values()
                )
            )

            # deletions finish before new and changed records start
            stop_flusher = self._start_opensearch_flusher()
            try:
                self.harvest_records(internal_records_to_delete)
                self.harvest_records(external_records_to_process)
            finally:
                stop_flusher()

        except (ExtractInternalException, ExtractExternalException):
            self.finish_job_with_status("error")
            return
        finally:
            # A harvest may end before the count or time threshold is reached.
            # Each final write runs even if the other fails.
            try:
                self.flush_pending_counts()
            except Exception as e:
                logger.exception("Failed to write final job counts: %s", e)
            self.finish_opensearch_writes()
            self.remove_downloaded_catalog()

    def harvest_records(self, records) -> None:
        """Run harvest() on each record, on HARVEST_RECORD_WORKERS threads.

        Record processing is mostly waiting on Postgres, OpenSearch, and
        MDTranslator, so a few threads overlap that waiting. With one worker
        records run in order on this thread, as before.
        """
        workers = record_worker_count()
        records = _records_until_stopped(records)
        if workers == 1:
            for record in records:
                record.harvest()
            return

        # create the shared client here rather than racing in the workers
        _ = self.opensearch
        # One single-threaded lane per worker. Records that would get the same
        # slug go to the same lane, so they keep catalog order and the first
        # one still gets the slug without a uuid suffix.
        lanes = [
            ThreadPoolExecutor(max_workers=1, thread_name_prefix=f"harvest-record-{n}")
            for n in range(workers)
        ]
        # cap queued records so a large source isn't pulled into memory
        max_in_flight = workers * 2
        in_flight = set()
        try:
            for record in records:
                if len(in_flight) >= max_in_flight:
                    done, in_flight = wait(in_flight, return_when=FIRST_COMPLETED)
                    for future in done:
                        future.result()
                lane = lanes[hash(record.slug_key()) % workers]
                in_flight.add(lane.submit(self._harvest_record_in_worker, record))
        except BaseException:
            # stopping (an error or SIGTERM): skip records not started yet
            for future in in_flight:
                future.cancel()
            raise
        finally:
            done, _ = wait(in_flight)
            for lane in lanes:
                lane.shutdown(wait=True)
        for future in done:
            future.result()

    def _start_opensearch_flusher(self):
        """Send queued search documents every OPENSEARCH_FLUSH_SECONDS while
        records run. Call the returned function to stop it; it waits for a
        send in progress so the final refresh covers it."""
        stop = threading.Event()

        def run():
            while not stop.wait(OPENSEARCH_FLUSH_SECONDS):
                self.flush_opensearch_documents()

        thread = threading.Thread(target=run, name="opensearch-flusher", daemon=True)
        thread.start()

        def stop_flusher():
            stop.set()
            thread.join()

        return stop_flusher

    def _harvest_record_in_worker(self, record) -> None:
        try:
            record.harvest()
        finally:
            # each worker thread has its own scoped session; hand its
            # connection back between records
            remove = getattr(self.db_interface.db, "remove", None)
            if remove is not None:
                remove()

    def finish_job_with_status(self, status: str):
        """
        update the job record in the db with the provided status and set
        date_finished. date_finished is set here because this function is
        either called on critical exception or the job has completed harvesting.
        """
        self.db_interface.update_harvest_job(
            self.job_id, {"status": status, "date_finished": get_datetime()}
        )

    def archive(self) -> None:
        """Purge the source's record data and mark it archived."""
        try:
            source = self.db_interface.get_harvest_source(self.id)
            message, status = self.db_interface.archive_harvest_source(
                self.id, source.archived_by, archive_job_id=self.job_id
            )
        except Exception as e:
            message, status = f"{self.name} failed to archive :: {repr(e)}", 500
        if status != 200:
            ArchiveJobException(message, self.job_id)
            return
        self.finish_job_with_status("complete")

    def report(self) -> None:
        """Assemble and record report for harvest job"""

        job_results = self.reporter.report()

        if self.job_type == "clear" and self.clear_complete is False:
            ClearJobException(
                f"{self.name} failed to clear completely",
                self.job_id,
            )

        # only label the job as "complete" if it hasn't errored out by now
        job = self.db_interface.get_harvest_job(self.job_id)
        if job.status != "error":
            job_status = {"status": "complete", "date_finished": get_datetime()}
            job_status.update(job_results)
            self.db_interface.update_harvest_job(self.job_id, job_status)

        if hasattr(self, "notification_emails") and self.notification_emails:
            job_errored = job.status == "error"
            if (
                self.notification_frequency == "always"
                or (
                    self.notification_frequency == "on_error"
                    and (job_errored or job_results["records_errored"])
                )
                or (
                    self.notification_frequency == "on_error_or_update"
                    and (
                        job_errored
                        or job_results["records_errored"]
                        or job_results["records_updated"]
                    )
                )
            ):
                try:
                    self.send_notification_emails(job_results, job_status=job.status)
                except SendNotificationException as e:
                    logging.error(
                        f"Error sending notification emails for job {self.job_id}: {e}"
                    )

    def send_notification_emails(
        self, job_results: dict, job_status: str = "complete"
    ) -> None:
        """Send harvest report emails to havest source POCs"""
        try:
            job_url = f"{SMTP_CONFIG['base_url']}/harvest_job/{self.job_id}"

            source = self.get_source_orm()
            org_name = source.org.name
            error_message = None
            error_field_summary = None
            sample_datasets = None

            if job_status == "error":
                subject = f"Harvest Job Failed for {self.name}"
                job_errors = self.db_interface.get_harvest_job_errors_by_job(
                    self.job_id
                )
                error_message = (
                    job_errors[-1].message
                    if job_errors
                    else "An unknown error occurred."
                )
                body = (
                    "A harvest job failed and did not complete.\n"
                    f"- Organization: {org_name}\n"
                    f"- Harvest source: {self.name}\n"
                    f"- Report recipients: {format_recipient_list(self.notification_emails)}\n"
                    f"- Error: {error_message}\n"
                    f"- Technical details: {job_url}\n\n"
                )
            else:
                subject = "Harvest Job Completed"

                report_section = ""
                if getattr(self, "send_report_email", False):
                    error_field_summary = group_record_error_fields(
                        self.db_interface.get_record_error_messages_summary_by_job(
                            self.job_id
                        )
                    )
                    sample_datasets = self.db_interface.get_datasets_by_source(
                        self.id, page=0, per_page=10
                    )
                    report_section = (
                        "\n"
                        + build_report_email_section(
                            error_field_summary, sample_datasets, CATALOG_BASE_URL
                        )
                        + "\n\n"
                    )

                body = (
                    "A harvest job has been successfully completed.\n"
                    f"- Organization: {org_name}\n"
                    f"- Harvest source: {self.name}\n"
                    f"- Report recipients: {format_recipient_list(self.notification_emails)}\n"
                    f"{report_section}"
                    f"- Technical details: {job_url}\n\n"
                    f"Summary of the job ({self.job_id}):\n"
                    f"- Records Added: {job_results['records_added']}\n"
                    f"- Records Updated: {job_results['records_updated']}\n"
                    f"- Records Deleted: {job_results['records_deleted']}\n"
                    f"- Records Unchanged: {job_results['records_ignored']}\n"
                    f"- Records Errored: {job_results['records_errored']}\n"
                    f"- Records Warned: {job_results['records_warned']}\n"
                    f"- Records Validated: {job_results['records_validated']}\n\n"
                )
            subject = with_environment_prefix(subject)
            support_recipient = SMTP_CONFIG.get("recipient")
            user_recipients = self.notification_emails
            all_recipients = [
                recipient
                for recipient in [support_recipient] + user_recipients
                if recipient
            ]

            for recipient in all_recipients:
                refresh_url = create_reharvest_url(
                    SMTP_CONFIG["base_url"],
                    os.getenv("FLASK_APP_SECRET_KEY"),
                    recipient,
                    self.id,
                    self.job_id,
                )
                frequency_notice = notification_frequency_notice(
                    source.notification_frequency
                )
                is_support_recipient = recipient == support_recipient
                unsubscribe_line = (
                    "" if is_support_recipient else f"{unsubscribe_guidance()}\n"
                )
                recipient_body = (
                    f"{body}"
                    "====\n"
                    "You received this email because you subscribed to harvester "
                    "updates.\n"
                    f"{unsubscribe_line}"
                    "Please do not reply to this email, as it is not monitored.\n\n"
                    "Updated your metadata?\n"
                    "You can request a reharvest without contacting the Data.gov "
                    "team.\n\n"
                    "Refresh this source:\n"
                    f"{refresh_url}\n\n"
                    "This link opens a confirmation page. "
                    f"{reharvest_link_guidance()}\n"
                    "Please don’t share it outside your agency."
                )
                if frequency_notice:
                    recipient_body += f"\n\n{frequency_notice.text}"
                html_body = render_harvest_job_email_html(
                    title=subject,
                    introduction=(
                        "A harvest job failed and did not complete."
                        if job_status == "error"
                        else "A harvest job has been successfully completed."
                    ),
                    organization_name=org_name,
                    source_name=self.name,
                    job_id=self.job_id,
                    job_url=job_url,
                    refresh_url=refresh_url,
                    job_results=job_results if job_status != "error" else None,
                    error_message=error_message,
                    error_field_summary=error_field_summary,
                    sample_datasets=sample_datasets,
                    catalog_base_url=CATALOG_BASE_URL,
                    notification_frequency=source.notification_frequency,
                    notification_emails=self.notification_emails,
                    unsubscribe_url=(
                        None if is_support_recipient else UNSUBSCRIBE_FORM_URL
                    ),
                )
                send_email_to_recipients(
                    [recipient], subject, recipient_body, html_body=html_body
                )
                logger.info(
                    "Reharvest link emailed recipient=%s source_id=%s report_job_id=%s",
                    recipient,
                    self.id,
                    self.job_id,
                )

        except Exception as e:
            logger.error(f"Error preparing or sending notification emails: {e}")
            raise SendNotificationException(
                f"Error preparing or sending notification emails for job {self.job_id}: {e}",
                self.job_id,
            )


@dataclass
class Record:
    """Class for Harvest Records"""

    _harvest_source: HarvestSource
    _identifier: str
    _source_raw: str = None
    _metadata_hash: str = ""
    _action: str = None
    _status: str = None
    _ckan_id: str = None
    _dataset_slug: str = None
    _date_finished: str = None
    _mdt_writer: str = "dcat_us"
    _mdt_msgs: str = ""
    _id: str = None
    _parent_identifier: str = None
    _record_type: str = "dataset"

    transformed_data: dict = None
    ckanified_metadata: dict = field(default_factory=lambda: {})
    # issues validate() stored without the live current-issue mirror
    _unmirrored_issues: list = field(default_factory=list, init=False, repr=False)
    reader_map: dict = field(
        default_factory=lambda: {
            "iso19115_1": "iso19115_2_datagov",
            "iso19115_2": "iso19115_2_datagov",
        }
    )

    @property
    def harvest_source(self) -> HarvestSource:
        return self._harvest_source

    @harvest_source.setter
    def harvest_source(self, value) -> None:
        if not isinstance(value, (HarvestSource, str)):
            raise ValueError(
                "harvest source must be either a HarvestSource instance or a string"
            )
        self._harvest_source = value

    @property
    def ckan_id(self) -> str:
        return self._ckan_id

    @ckan_id.setter
    def ckan_id(self, value) -> None:
        self._ckan_id = value

    @property
    def id(self) -> str:
        return self._id

    @id.setter
    def id(self, value) -> None:
        self._id = value

    @property
    def dataset_slug(self) -> str:
        return self._dataset_slug

    @dataset_slug.setter
    def dataset_slug(self, value) -> None:
        self._dataset_slug = value

    @property
    def date_finished(self) -> str:
        return self._date_finished

    @property
    def mdt_writer(self) -> str:
        return self._mdt_writer

    @property
    def mdt_msgs(self) -> str:
        return self._mdt_msgs

    @mdt_msgs.setter
    def mdt_msgs(self, value) -> str:
        if not isinstance(value, str):
            raise ValueError("MDTranslator messages must be a string")
        self._mdt_msgs = value

    @property
    def identifier(self) -> str:
        return self._identifier

    @property
    def parent_identifier(self) -> str:
        return self._parent_identifier

    @property
    def record_type(self) -> str:
        return self._record_type

    @property
    def source_raw(self) -> str:
        return self._source_raw

    @property
    def metadata_hash(self) -> str:
        return self._metadata_hash

    @property
    def action(self) -> str:
        return self._action

    @action.setter
    def action(self, value) -> None:
        if value not in ["create", "update", "delete", None]:
            raise ValueError("Unknown action being set to record")
        self._action = value

    @property
    def status(self) -> None:
        return self._status

    @status.setter
    def status(self, value) -> None:
        if not isinstance(value, str):
            raise ValueError("status must be a string")
        self._status = value

    @staticmethod
    def _is_valid_url(url: str) -> bool:
        """Return whether a string is a valid URL."""
        return Draft202012Validator(
            {"type": "string", "format": "uri"},
            format_checker=Draft202012Validator.FORMAT_CHECKER,
        ).is_valid(url)

    def is_valid_describedByType(self, described_by_type: str) -> bool:
        """Return whether a string is a valid describedByType."""

        return Draft202012Validator(
            self.harvest_source.dataset_schema["properties"]["describedByType"],
            format_checker=FormatChecker(),
        ).is_valid(described_by_type)

    def harvest(self) -> None:
        """
        this is the main harvest function for a record instance. it runs the compare,
        transform (when needed), DCATUS v1.1 validation, and synchronization with ckan. this process
        handles the create, update, delete, and do-nothing (just skips).
        """
        try:
            if self.action == "delete":
                synched_with_ckan = self.sync()
                if (
                    self.harvest_source.job_type == "clear"
                    and synched_with_ckan is False
                ):
                    self.harvest_source.clear_complete = False
                self.harvest_source.db_interface.clear_current_record_issues(
                    self.harvest_source.id, self.record_type, self.identifier
                )
                return
            self.compare()
            if self.action is None:
                return
            if self.harvest_source.schema_type.startswith("iso19115"):
                self.transform()
                self.add_parent()
                self.replace_identifier()
                self.fill_placeholders()
                self.improve_distributions()
                self._save_transformed_data()
            self.validate()
            self.sync_current_issues()
            self.sync()
        except (
            CompareException,
            TransformationException,
        ):
            pass

    def compare(self) -> None:
        """
        this function determines the work (or lack of work) needing to be
        done on the record instance. the work is either create, update, or
        None. None means the record is synchronized with the source and nothing
        needs to be done. we have the latest state of the record.
        """
        internal_record = self.harvest_source.internal_records.get(
            (self.identifier, self.record_type), None
        )

        if internal_record is not None:
            not_same_hash = internal_record.metadata_hash != self.metadata_hash
            # parent_identifier is excluded from metadata_hash, so check separately
            parent_changed = self.parent_identifier != internal_record.parent_identifier
            # TODO: should a force-harvest be an update or a create?
            if (
                not_same_hash
                or parent_changed
                or self.harvest_source.job_type == "force_harvest"
            ):
                self.action = "update"
                self.ckan_id = internal_record.ckan_id
                self.dataset_slug = internal_record.dataset_slug
        else:
            self.action = "create"

        if self.action is not None:
            self.write_compare_to_db()
        else:
            self.harvest_source.update_job_record_count_by_action(None)

    def write_compare_to_db(self) -> None:
        try:
            record_mapping = make_record_mapping(self)
            db_record = self.harvest_source.db_interface.add_harvest_record(
                record_mapping, reload=False
            )
            self.id = db_record.id
        except Exception as e:
            raise CompareException(
                f"{self.harvest_source.name} {self.harvest_source.url} failed to write compare to db. :: {repr(e)}",
                self.harvest_source.job_id,
            )

    def transform(self) -> None:
        data = {
            "file": self.source_raw,
            "reader": self.reader_map[self.harvest_source.schema_type],
            "writer": self.mdt_writer,
        }

        mdt_url = os.getenv("MDTRANSLATOR_URL")
        try:
            resp = requests.post(mdt_url, json=data, headers={"User-Agent": USER_AGENT})
            # this will raise an HTTPError for bad responses (4xx, 5xx)
            # so we can handle them in the except block, we also will have
            # access to the response object
            resp.raise_for_status()
            if 200 <= resp.status_code < 300:
                data = resp.json()
                logger.info(
                    f"successfully transformed record: {self.identifier} db id: {self.id}"
                )
                self.transformed_data = json.loads(data["writerOutput"])

        except HTTPError as err:
            logger.error("Error: %s - Status Code: %s", err, resp.status_code)
            if resp.status_code == 422:
                data = resp.json()
                self.mdt_msgs = prepare_transform_msg(data)
                self.status = "error"
                self.harvest_source.update_job_record_count_by_action("errored")
                raise TransformationException(
                    f"record failed to transform: {self.mdt_msgs}",
                    self.harvest_source.job_id,
                    self.id,
                )
            else:
                self.status = "error"
                self.harvest_source.update_job_record_count_by_action("errored")
                raise TransformationException(
                    f"record failed to transform because of unexpected status code: {resp.status_code}",
                    self.harvest_source.job_id,
                    self.id,
                )

        except Timeout:
            logger.error("Request timed out")
            self.status = "error"
            self.harvest_source.update_job_record_count_by_action("errored")
            raise TransformationException(
                "record failed to transform due to request timeout",
                self.harvest_source.job_id,
                self.id,
            )

        except Exception as err:
            logger.info("Unexpected error: %s", err)
            self.status = "error"
            self.harvest_source.update_job_record_count_by_action("errored")
            raise TransformationException(
                f"record failed to transform with error: {err}",
                self.harvest_source.job_id,
                self.id,
            )

    def replace_identifier(self) -> None:
        """
        mdtranslator can derive an 'identifier' field from ISO docs but we don't
        want that. we want the URL as the identifier.
        """
        self.transformed_data["identifier"] = self.identifier

    def add_parent(self) -> None:
        """Add parent information to transformed_data for waf-collections.

        mdtranslator can derive 'isPartOf' but we want to prioritize
        self.parent_identifier when available
        """
        if self.parent_identifier:
            self.transformed_data["isPartOf"] = self.parent_identifier

    def add_geospatial(self) -> None:
        """
        adds the term "geospatial" in the "theme" array when not present
        """
        if not self.transformed_data.get("theme"):
            self.transformed_data["theme"] = ["geospatial"]
        else:
            has_spatial_theme = any(
                label.strip().lower() == "geospatial"
                for label in self.transformed_data["theme"]
            )
            if not has_spatial_theme:
                self.transformed_data["theme"].append("geospatial")

    def fill_placeholders(self) -> None:
        """Fill in placeholder values to prevent some validation errors.

        We work directly on the self.transformed_data dict.
        """
        # missing contactPoint or it's empty
        if not self.transformed_data.get("contactPoint"):
            logger.warning(
                "Record %s missing contactPoint, using default value",
                self.identifier,
            )
            self.transformed_data["contactPoint"] = {
                "fn": "Not provided - Contact data.gov",
                "hasEmail": "mailto:datagovsupport@gsa.gov",
            }

        if not self.transformed_data.get("description"):
            logger.warning(
                "Record %s missing description, using default value",
                self.identifier,
            )
            self.transformed_data["description"] = "No description was provided."

        if not self.transformed_data.get("keyword"):
            logger.warning(
                "Record %s missing keyword, using default value",
                self.identifier,
            )
            self.transformed_data["keyword"] = ["__"]

        if not self.transformed_data.get("publisher"):
            logger.warning(
                "Record %s missing publisher, using organization name",
                self.identifier,
            )
            # publisher defaults to the harvest source's organization
            # information
            self.transformed_data["publisher"] = {
                "name": self.harvest_source.get_source_orm().org.name
            }

        if not self.is_valid_describedByType(
            self.transformed_data.get("describedByType", "")
        ):
            self.transformed_data["describedByType"] = "application/octet-stream"

        # If distribution items have a downloadURL or accessURL,
        # check if it just needs an "https://" at the beginning
        # to be valid
        def _guess_better_url_in_item(item, key):
            url = item.get(key)
            if url is not None and not self._is_valid_url(url):
                # it exists and isn't valid
                candidate = "https://" + url
                if self._is_valid_url(candidate):
                    logger.warning(
                        "Record %s distribution %s missing protocol, adding https://",
                        self.identifier,
                        key,
                    )
                    item[key] = candidate

        for dist_item in self.transformed_data.get("distribution", []):
            _guess_better_url_in_item(dist_item, "downloadURL")
            _guess_better_url_in_item(dist_item, "accessURL")
            if not self.is_valid_describedByType(dist_item.get("describedByType", "")):
                dist_item["describedByType"] = "application/octet-stream"

        # add geospatial placeholder for ISO records
        self.add_geospatial()

    def improve_distributions(self) -> None:
        """
        calculate mediatype and adding landing page as distribution when available
        """
        self.transformed_data = prepare_distributions(self.transformed_data)

    def _save_transformed_data(self) -> None:
        if self.transformed_data is None or self.id is None:
            return

        try:
            self.harvest_source.db_interface.update_harvest_record(
                self.id,
                {"source_transform": self.transformed_data},
            )
        except Exception as e:
            logger.error(
                "Failed to persist source_transform for record %s: %s",
                self.id,
                repr(e),
            )

    def _report_error(self, e):
        """Report an exception to the database.

        This does not re-raise the exception, it logs it and
        execution proceeds. If callers want to raise, they need
        to `raise e` after calling this method.
        """

        e_msg, error_type = self._error_message_and_type(e)

        self.status = "error"
        log_non_critical_error(
            e_msg,
            self.harvest_source.job_id,
            self.id,
            error_type,
            emit_log=False,
        )

    @staticmethod
    def _error_message_and_type(e) -> tuple[str, str]:
        e_msg = re.sub(r"\\+", r"\\", repr(e))
        error_type = (
            VALIDATION_ERROR_TYPE
            if isinstance(e, ValidationError)
            else e.__class__.__name__
        )
        return e_msg, error_type

    def _report_validation_issues(self, errors: list, warnings: list) -> None:
        """Persist validate()'s errors and warnings together, with the same
        rows _report_error and _report_warning would write one at a time."""

        def row(message, issue_type, severity):
            return {
                "message": message,
                "type": issue_type,
                "date_created": datetime.now(timezone.utc),
                "harvest_job_id": self.harvest_source.job_id,
                "harvest_record_id": self.id,
                "severity": severity,
            }

        rows = [row(*self._error_message_and_type(e), "error") for e in errors]
        rows += [row(w.message, w.warning_type, "warning") for w in warnings]
        if not rows:
            return
        # harvest() calls sync_current_issues() next, which rebuilds this
        # record's current issues from these rows
        self._unmirrored_issues = (
            self.harvest_source.db_interface.add_harvest_record_errors(
                rows, mirror=False
            )
        )
        if errors:
            self.status = "error"
            self.harvest_source.db_interface.update_harvest_record(
                self.id, {"status": "error"}
            )

    def _report_warning(self, warning: DcatWarning) -> None:
        """Persist a DCAT-US 3 content-quality warning.

        Unlike _report_error, this never changes the record's status: a
        warning is not a failure and must not clobber an errored (or
        successful) record's status.
        """
        log_non_critical_error(
            warning.message,
            self.harvest_source.job_id,
            self.id,
            warning.warning_type,
            is_error=False,
            emit_log=False,
            severity="warning",
        )

    def validate(self) -> None:
        """Validate a single record.

        Run our jsconschema validator against the raw JSON record or the
        transformed JSON data.

        Returns True if the record is valid, False if it is not.
        """
        # TODO: create a different status for transformation exceptions
        # so they aren't confused with validation issues
        logger.info(f"validating {self.identifier}")
        if self.transformed_data is None:
            try:
                record = json.loads(self.source_raw)
            except json.JSONDecodeError as e:
                self._report_error(e)
                self.harvest_source.update_job_record_count_by_action("errored")
                return False
        else:
            record = self.transformed_data

        validator = self.harvest_source.validator_for(self.record_type)
        errors = list(assemble_validation_errors(validator.iter_errors(record)))
        valid = not errors
        warnings = []

        # DCAT-US 3 content-quality warnings are detected regardless of schema
        # validity and never change the record's status. A record can be both
        # validated (or errored) and warned.
        if self.harvest_source.schema_type == "dcatus3.0":
            # Matched literally, as the public validator does (it can't afford
            # wildcard matching); real place names never contain % _ or \.
            warnings = detect_dcat_warnings(
                record,
                partial(
                    self.harvest_source.geo_from_string,
                    literal=True,
                ),
            )
            if warnings:
                self.harvest_source.update_job_record_count_by_action("warned")

        self._report_validation_issues(errors, warnings)

        if valid:
            self.harvest_source.update_job_record_count_by_action("validated")
            logger.info("Validated record %s successfully", self.identifier)
            return True
        else:
            # update the reporter only once even with multiple errors
            self.harvest_source.update_job_record_count_by_action("errored")
            logger.error(
                "Validation failed for record %s: %d error(s)",
                self.identifier,
                len(errors),
            )
            return False

    def sync_current_issues(self) -> None:
        """Refresh this record's current-issue state with whatever
        validate() just reported (#6440)."""
        if self.id is None:
            return
        synced = self.harvest_source.db_interface.sync_current_record_issues(
            self.harvest_source.id,
            self.record_type,
            self.identifier,
            self.id,
            skip_types=(DuplicateIdentifierException.__name__,),
        )
        if not synced and self._unmirrored_issues:
            # validate() skipped the live mirror for these, so don't lose them
            self.harvest_source.db_interface.mirror_current_record_issues(
                self._unmirrored_issues
            )
        self._unmirrored_issues = []

    def _metadata_for_dataset(self):
        if self.transformed_data is not None:
            return self.transformed_data

        if self.source_raw is None:
            raise ValueError("Record missing source_raw for dataset persistence")

        return json.loads(self.source_raw)

    def _dataset_payload(self, metadata: dict) -> dict:
        if not self.dataset_slug:
            raise ValueError("Record slug is not set for dataset persistence")

        if self.date_finished is None:
            raise ValueError(
                "Record date_finished is not set; cannot build dataset payload"
            )

        payload = {
            "slug": self.dataset_slug,
            "dcat": metadata,
            "type": self.record_type,
            "organization_id": self.harvest_source.organization_id,
            "harvest_source_id": self.harvest_source.id,
            "harvest_record_id": self.id,
            "last_harvested_date": self.date_finished,
        }

        spatial_value = metadata.get("spatial")
        if self.harvest_source.schema_type.startswith("iso19115") and spatial_value:
            spatial_value = munge_spatial(spatial_value)

        translated_spatial = translate_spatial_to_geojson(
            spatial_value, self.harvest_source.geo_from_string
        )
        payload["translated_spatial"] = translated_spatial
        try:
            if metadata.get("spatial") and translated_spatial is None:
                raise SpatialTransformationException(
                    spatial_transformation_message(metadata.get("spatial")),
                    self.harvest_source.job_id,
                    self.id,
                    is_error=False,
                    severity="warning",
                )
        except SpatialTransformationException:
            self.harvest_source.update_job_record_count_by_action("warned")
            pass

        return payload

    def _index_dataset_in_opensearch(self, dataset) -> None:
        """Build the dataset's search document now, so a bad document fails
        this record, and queue it for the next bulk index."""
        client = self.harvest_source.opensearch
        if client is None:
            if dataset is not None:
                logger.warning(
                    "OpenSearch client not configured; skipping indexing for dataset (slug: %s)",
                    dataset.slug if hasattr(dataset, "slug") else "unknown",
                )
            return
        if dataset is None:
            return
        from search.documents import DatasetDocument

        try:
            document = DatasetDocument(dataset).dataset_to_document()
        except EmptyFieldNameException as e:
            logger.error(
                "Validation failed for dataset %s (slug %s): %s",
                dataset.id,
                dataset.slug,
                str(e),
            )
            raise
        except Exception as e:
            logger.exception(
                "OpenSearch indexing error for dataset %s (slug %s): %s",
                dataset.id,
                dataset.slug,
                e,
            )
            return
        self.harvest_source.queue_opensearch_document(document)

    def _delete_dataset_from_opensearch(self, dataset) -> None:
        client = self.harvest_source.opensearch
        if client is None:
            if dataset is not None:
                logger.warning(
                    "OpenSearch client not configured; skipping removal for dataset (slug: %s)",
                    dataset.slug if hasattr(dataset, "slug") else "unknown",
                )
            return
        if dataset is None:
            return
        try:
            client.delete_dataset_by_id(dataset.id, refresh_after=False)
            self.harvest_source.note_opensearch_change()
            logger.info(
                "Removed dataset (slug: %s) from OpenSearch index",
                dataset.slug,
            )
        except Exception as e:
            logger.exception(
                "OpenSearch delete error for dataset %s (slug %s): %s",
                dataset.id,
                dataset.slug,
                e,
            )

    def sync(self):
        pending_written_on_failure = False
        try:
            if self.status == "error":
                return False

            if self.record_type in RECORD_TYPES_WITHOUT_DATASET_ROW:
                # no downstream table for these record types yet; persist
                # as a HarvestRecord only.
                self.status = "success"
                self.harvest_source.update_job_record_count_by_action(self.action)
                self.update_self_in_db()
                return True

            metadata = None
            if self.action in ("create", "update"):
                metadata = self._metadata_for_dataset()
                if self.record_type != "dataset" and not metadata.get("identifier"):
                    # e.g. DatasetSeries has no "identifier" field, only "@id".
                    metadata["identifier"] = self.identifier
                if self.parent_identifier and not metadata.get("isPartOf"):
                    # add_parent() covers the ISO path; dcatus3.0 series
                    # members and service-served datasets carry their
                    # parent_identifier here instead, so it never reaches
                    # dcat unless set explicitly.
                    metadata["isPartOf"] = self.parent_identifier
                if not self.dataset_slug:
                    self.dataset_slug = munge_title_to_name(metadata["title"])

            # stays the final status if the dataset write below doesn't land;
            # the record is only written once that write has been attempted
            # (or, if it raises, in the except below)
            self.status = "dataset_pending"
            self._ensure_date_finished()
            pending_written_on_failure = True
            self.harvest_source.update_job_record_count_by_action(self.action)

            if self.action in ("create", "update") and metadata is not None:
                dataset_payload = self._dataset_payload(metadata)
                dataset = None
                try:
                    if self.action == "create":
                        dataset = self._insert_dataset_with_unique_slug(dataset_payload)
                        if dataset:
                            logger.info(
                                "Created dataset '%s' (slug: %s) from record %s",
                                metadata.get("title", "Unknown"),
                                dataset.slug,
                                self.identifier,
                            )
                    else:
                        update_payload = {
                            k: v for k, v in dataset_payload.items() if k != "slug"
                        }
                        update_payload["slug"] = self.dataset_slug
                        dataset = self.harvest_source.db_interface.upsert_dataset(
                            update_payload
                        )
                        if dataset:
                            logger.info(
                                "Updated dataset '%s' (slug: %s) from record %s",
                                metadata.get("title", "Unknown"),
                                dataset.slug,
                                self.identifier,
                            )
                    if dataset:
                        self.status = "success"
                    self._index_dataset_in_opensearch(dataset)
                except EmptyFieldNameException as e:
                    if dataset:
                        self.harvest_source.db_interface.delete_dataset_by_slug(
                            dataset.slug
                        )
                        logger.info(
                            "Rolled back dataset %s due to validation error",
                            dataset.slug,
                        )
                    log_non_critical_error(
                        str(e),
                        self.harvest_source.job_id,
                        self.id,
                        "EmptyFieldNameException",
                    )
                    self.status = "error"
                    self.harvest_source.update_job_record_count_by_action("errored")
                    logger.error(
                        "Dataset validation failed for identifier %s: %s",
                        self.identifier,
                        str(e),
                    )
            elif self.action == "delete" and self.dataset_slug:
                dataset = self.harvest_source.db_interface.get_dataset_by_slug(
                    self.dataset_slug
                )
                deleted = self.harvest_source.db_interface.delete_dataset_by_slug(
                    self.dataset_slug
                )
                if deleted:
                    self.status = "success"
                    logger.info(
                        "Deleted dataset (slug: %s) - no longer present in source",
                        self.dataset_slug,
                    )
                    self._delete_dataset_from_opensearch(dataset)

            self.update_self_in_db()

            return True

        except Exception as e:
            logger.error(f"error syncing record: {e}")
            if pending_written_on_failure:
                # the record used to be written as dataset_pending before the
                # dataset write; keep leaving that row when the write fails
                self.status = "dataset_pending"
                try:
                    self.update_self_in_db()
                except Exception as write_error:
                    logger.error(f"error recording pending status: {write_error}")
            self.status = "error"
            self.harvest_source.update_job_record_count_by_action("errored")

        return False

    def slug_key(self) -> str:
        """The slug this record's title would produce, read from the raw
        source; harvest_records uses it to keep same-slug records in order.
        Falls back to the identifier when no title can be read."""
        title = None
        try:
            if self.harvest_source.schema_type.startswith("iso19115"):
                # the dataset's own citation; earlier titles in the document
                # cite things like the coordinate reference system
                raw = self.source_raw or ""
                start = max(raw.find("identificationInfo"), 0)
                match = ISO_TITLE_PATTERN.search(raw, start)
                title = match.group(1) if match else None
            else:
                title = json.loads(self.source_raw).get("title")
        except (ValueError, AttributeError, TypeError):
            pass
        if not isinstance(title, str) or not title.strip():
            return f"identifier:{self.identifier}"
        return munge_title_to_name(title)

    def _ensure_date_finished(self) -> None:
        if not self._date_finished:
            self._date_finished = get_datetime()

    def update_self_in_db(self) -> bool:
        self._ensure_date_finished()

        data = {
            "status": self.status,
            "date_finished": self._date_finished,
        }
        if self.ckan_id is not None:
            data["ckan_id"] = self.ckan_id

        if self.harvest_source.job_type == "force_harvest":
            data["harvest_job_id"] = self.harvest_source.job_id

        self.harvest_source.db_interface.update_harvest_record(
            self.id,
            data,
        )

    def _insert_dataset_with_unique_slug(self, dataset_payload: dict) -> object:
        """Persist a dataset, retrying with a unique slug when needed."""

        while True:
            try:
                return self.harvest_source.db_interface.insert_dataset(dataset_payload)
            except IntegrityError as error:
                if not self._is_slug_unique_violation(error):
                    raise

                logger.warning(
                    "Dataset slug '%s' already exists; generating a new slug",
                    self.dataset_slug,
                )
                self.dataset_slug = add_uuid_to_package_name(self.dataset_slug)
                dataset_payload["slug"] = self.dataset_slug

    @staticmethod
    def _is_slug_unique_violation(error: IntegrityError) -> bool:
        constraint = getattr(getattr(error, "orig", None), "diag", None)
        if constraint is not None:
            if getattr(constraint, "constraint_name", None) == "dataset_slug_key":
                return True

        message = str(getattr(error, "orig", error)).lower()
        return "dataset" in message and "slug" in message and "unique" in message


def harvest_job_starter(job_id, job_type="harvest"):
    logger.info(f"Harvest job starting for JobId: {job_id}")
    harvest_source = HarvestSource(job_id, job_type)

    # Check if another job is already in progress for this source
    jobs = harvest_source.db_interface.get_in_progress_jobs()
    for job in jobs:
        if job.harvest_source_id == harvest_source.id and job.id != job_id:
            logger.error(
                f"Job {job.id} is already in progress for source {harvest_source.name}. Exiting."
            )
            harvest_source.finish_job_with_status("error")
            return
    # Check if another task is already running this job
    handler = create_task_handler()
    running_tasks = handler.get_running_app_tasks()
    running_harvest_ids = handler.job_ids_from_tasks(running_tasks)
    if isinstance(running_harvest_ids, list) and running_harvest_ids.count(job_id) > 1:
        logger.error(f"Job {job_id} is already running in another task. Exiting.")
        # Don't finish the job here, just exit to prevent duplicate processing
        return

    if job_type in ["harvest", "force_harvest", "clear"]:
        harvest_source.run_full_harvest()

    if job_type == "archive":
        harvest_source.archive()

    if job_type == "validate":
        try:
            harvest_source.acquire_minimum_external_data()
            for record in harvest_source.external_records_to_process():
                if harvest_source.schema_type.startswith("iso19115"):
                    record.transform()
                try:
                    record.validate()
                except:  # noqa: E722
                    pass
        finally:
            harvest_source.remove_downloaded_catalog()

    # generate harvest job report
    if job_type != "archive":
        harvest_source.report()

    logger.info(f"Harvest job completed for JobId: {job_id}")

    # close the db connection after job to prevent persistent open connections
    harvest_source.db_interface.close()


def check_for_more_work():
    """Call back to the load manager to start new tasks.

    At the end of the harvest job, look for whether there are still new
    jobs to be done and schedule at most one new task.
    """
    try:
        LoadManager()._start_new_jobs(check_from_task=True)
    except Exception as e:
        logger.error(f"Error checking for more work: {repr(e)}")
        # We don't want to raise here, just log the error and continue
        # This is to ensure that the harvest job can finish gracefully
        # even if there is an issue with checking for more work.
        # The application should pick up jobs every 15 minutes,
        # this is only for speed.
        return

    # emit new relic custom event for db idle-in-transaction monitoring
    new_relic_monitor_db_activity = (
        os.getenv("NEW_RELIC_MONITOR_DB_ACTIVITY", "false").lower() == "true"
    )
    if new_relic_monitor_db_activity:
        from scripts.new_relic_db_monitor import emit_idle_transaction_event

        emit_idle_transaction_event()


def _stop_on_sigterm(signum, frame):
    # CF sends SIGTERM, then SIGKILL after a grace period. Raising here could
    # land inside a database write and break the session the final writes
    # need, so only ask the record loop to stop at its next safe point.
    logger.warning("Received SIGTERM; stopping after the current record")
    _stop_requested.set()


if __name__ == "__main__":
    import signal
    import sys

    from harvester.utils.general_utils import (
        parse_args,
    )

    signal.signal(signal.SIGTERM, _stop_on_sigterm)
    exit_code = 0
    stopped = False

    try:
        args = parse_args(sys.argv[1:])
        harvest_job_starter(args.jobId, args.jobType)
    except HarvestStopped:
        logger.warning("Harvest stopped by signal")
        exit_code = 128 + signal.SIGTERM
        stopped = True
    except Exception as e:
        logger.error(f"Harvest has experienced an error :: {repr(e)}")
        exit_code = 1
    finally:
        if not stopped:
            check_for_more_work()
        sys.exit(exit_code)
