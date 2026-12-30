import logging
import re
import uuid
from datetime import datetime, timedelta, timezone
from itertools import batched
from typing import List, Optional

import sqlalchemy.sql.operators as sa_operators
from sqlalchemy import (
    Enum,
    Text,
    asc,
    cast,
    desc,
    exists,
    func,
    inspect,
    literal,
    or_,
    select,
    text,
    tuple_,
)
from sqlalchemy.dialects.postgresql import JSONB, insert
from sqlalchemy.exc import NoResultFound
from sqlalchemy.orm import aliased, lazyload, load_only

from database.configs import PaginationConfig
from database.decorators import count, count_wrapper, paginate
from database.models import (
    Dataset,
    DatasetViewCount,
    HarvestJob,
    HarvestJobError,
    HarvestRecord,
    HarvestRecordCurrentIssue,
    HarvestRecordError,
    HarvestSource,
    HarvestUser,
    Locations,
    Organization,
    db,
)

PAGINATE_ENTRIES_PER_PAGE = 10
PAGINATE_START_PAGE = 0

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger()

JOB_TYPES_BLOCKED_BY_SOURCE_LOCK = ("harvest", "force_harvest")
ACTIVE_JOB_STATUSES = ("new", "in_progress")


class HarvestSourceLockedError(Exception):
    """A locked source cannot queue or start a harvest."""


class StaleReharvestLinkError(Exception):
    """The linked report job is no longer the source's latest job."""


class HarvesterDBInterface:
    pagination = PaginationConfig(
        entries_per_page=PAGINATE_ENTRIES_PER_PAGE,
        start_page=PAGINATE_START_PAGE,
    )

    def __init__(self, session=None):
        self.db = session if session else db.session

    def get_model_fields_by_filter(self, model, fields_filter=None):
        """
        Return Column objects from model, filtered by fields_filter list.
        """
        if fields_filter is None:
            field_names = [field.name for field in model.__table__.columns]
        else:
            field_names = [
                field.name
                for field in model.__table__.columns
                if field.name in fields_filter
            ]

        return [getattr(model, field) for field in field_names]

    # Postgres enum columns don't define a LIKE operator, so these text-pattern
    # operators need the column cast to text first to work against them.
    TEXT_PATTERN_OPERATORS = {
        "like_op",
        "notlike_op",
        "ilike_op",
        "notilike_op",
        "startswith_op",
        "endswith_op",
        "contains_op",
    }

    FACET_OPERATORS = {
        "eq",
        "ne",
        "gt",
        "ge",
        "lt",
        "le",
    } | TEXT_PATTERN_OPERATORS

    FACET_BLOCKED_COLUMNS = {"source_raw", "source_transform", "dcatus_catalog"}

    @staticmethod
    def query_filter_builder(model, facets_string):
        """Builds a list of filter expressions from a comma-separated string of facets

        Each facet is of the form "column op value" where `column` is a
        column name from the model, `op` is one of the operators in
        `sqlalchemy.sql.operators` like "eq" or "like_op", and `value` is
        a literal value for the operator.

        The facet string is split on comma characters, so it isn't possible
        to include commas in the literal values.

        This can raise exceptions if the filters specify nonsensical things about
        the model. Callers should handle these exceptions.
        """
        # empty facet string doesn't play well with our loop below
        if not facets_string:
            return []

        facets = []
        for this_facet in facets_string.split(","):
            column_name, op, value = this_facet.split(maxsplit=2)
            if op not in HarvesterDBInterface.FACET_OPERATORS:
                raise UnsupportedFacetOperatorException(op)
            # this could raise an attribute error
            column = getattr(model, column_name)
            if column_name in HarvesterDBInterface.FACET_BLOCKED_COLUMNS or (
                isinstance(column.type, JSONB)
            ):
                raise UnsupportedFacetColumnException(column_name)
            operator = getattr(sa_operators, op)
            column_type = column.type
            if (
                isinstance(column_type, Enum)
                and op in HarvesterDBInterface.TEXT_PATTERN_OPERATORS
            ):
                column = cast(column, Text)
                column_type = Text()
            facets.append(operator(column, literal(value, type_=column_type)))
        return facets

    @staticmethod
    def _to_dict(obj):
        if obj is None:
            return {}

        def to_dict_helper(obj):
            return {
                c.key: getattr(obj, c.key) for c in inspect(obj).mapper.column_attrs
            }

        if isinstance(obj, list):
            return [to_dict_helper(x) for x in obj]
        else:
            return to_dict_helper(obj)

    @staticmethod
    def _to_list(obj):
        def to_list_helper(obj):
            return [getattr(obj, c.key) for c in inspect(obj).mapper.column_attrs]

        if isinstance(obj, list):
            return [to_list_helper(x) for x in obj]
        else:
            return to_list_helper(obj)

    ## ORGANIZATIONS
    def add_organization(self, org_data):
        try:
            new_org = Organization(**org_data)
            self.db.add(new_org)
            self.db.commit()
            self.db.refresh(new_org)
            return new_org
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()
            return None

    def get_organization(self, org_id):
        return self.db.query(Organization).filter_by(id=org_id).first()

    def get_all_organizations(self):
        orgs = self.db.query(Organization).all()
        return [org for org in orgs]

    def get_organization_by_slug(self, slug):
        return self.db.query(Organization).filter(Organization.slug == slug).first()

    def get_organization_by_alias(self, alias):
        return (
            self.db.query(Organization).filter(Organization.aliases.any(alias)).first()
        )

    def update_organization(self, org_id, updates):
        try:
            org = self.db.get(Organization, org_id)

            for key, value in updates.items():
                if hasattr(org, key):
                    setattr(org, key, value)
                else:
                    logger.warning(
                        "Warning: non-existing field '%s' in organization", key
                    )

            self.db.commit()
            return org

        except NoResultFound:
            self.db.rollback()
            return None

    def delete_organization(self, org_id):
        org = self.db.get(Organization, org_id)
        if org is None:
            return None

        harvest_sources = (
            self.db.query(HarvestSource)
            .filter(HarvestSource.organization_id == org_id)
            .all()
        )

        if len(harvest_sources) == 0:
            self.db.delete(org)
            self.db.commit()
            return (f"Deleted organization with ID:{org_id} successfully", 200)
        else:
            # ruff: noqa: E501
            return (
                f"Failed: {len(harvest_sources)} harvest sources in the organization, please delete those first.",
                409,
            )

    ## HARVEST SOURCES
    def harvest_source_save_error_message(self, error: Exception) -> str:
        """Return a user-facing message for harvest source persistence errors."""
        orig = getattr(error, "orig", error)
        constraint_name = getattr(getattr(orig, "diag", None), "constraint_name", None)
        if constraint_name == "harvest_source_url_key":
            return (
                "A harvest source with this URL already exists. "
                "Use a different URL or edit the existing source."
            )
        return "Failed to add harvest source."

    def try_add_harvest_source(self, source_data):
        try:
            new_source = HarvestSource(**source_data)
            self.db.add(new_source)
            self.db.commit()
            self.db.refresh(new_source)
            return new_source, None
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()
            return None, self.harvest_source_save_error_message(e)

    def add_harvest_source(self, source_data):
        source, _ = self.try_add_harvest_source(source_data)
        return source

    def get_harvest_source_by_url(self, url: str):
        return self.db.query(HarvestSource).filter_by(url=url).first()

    def get_harvest_source_by_url_excluding_id(self, url: str, exclude_id: str):
        """Like get_harvest_source_by_url, but excludes exclude_id -- used on
        edit so a source isn't flagged as a duplicate of itself. A UNIQUE
        index check on UPDATE compares against every other row sharing the
        value, including a pre-existing duplicate from before this
        constraint existed, not just the row's own prior value."""
        return (
            self.db.query(HarvestSource)
            .filter(HarvestSource.url == url, HarvestSource.id != exclude_id)
            .first()
        )

    def get_harvest_source(self, source_id):
        result = self.db.query(HarvestSource).filter_by(id=source_id).first()
        return result

    def get_harvest_source_by_org(self, org_id, include_archived=False):
        """Get harvest sources for an organization.

        Args:
            org_id: ID of the organization
            include_archived: If False, exclude archived sources. If True, include
                             archived sources but sort them to the end of the list.

        Returns:
            List of HarvestSource objects
        """
        query = self.db.query(HarvestSource).filter_by(organization_id=org_id)

        if not include_archived:
            query = query.filter(~HarvestSource.is_archived)

        query = query.order_by(
            HarvestSource.is_archived.asc(), HarvestSource.name.asc()
        )

        return query.all()

    def get_harvest_source_by_jobid(self, jobid):
        harvest_job = self.db.query(HarvestJob).filter_by(id=jobid).first()
        if harvest_job is None:
            return None
        else:
            return harvest_job.source

    def get_all_harvest_sources(self, include_archived=False):
        """Get all harvest sources, optionally excluding archived ones.

        Args:
            include_archived: If False, exclude archived sources. If True, include
                             archived sources but sort them to the end of the list.

        Returns:
            List of HarvestSource objects
        """
        query = self.db.query(HarvestSource)

        if not include_archived:
            query = query.filter(~HarvestSource.is_archived)

        query = query.order_by(
            HarvestSource.is_archived.asc(), HarvestSource.name.asc()
        )

        return query.all()

    def update_harvest_source(self, source_id, updates):
        source, _ = self.try_update_harvest_source(source_id, updates)
        return source

    def try_update_harvest_source(self, source_id, updates):
        """Like update_harvest_source, but returns (source, error_message)
        instead of letting a constraint violation (e.g. duplicate URL)
        propagate as an unhandled 500."""
        new_url = updates.get("url")
        if new_url:
            conflict = self.get_harvest_source_by_url_excluding_id(new_url, source_id)
            if conflict:
                return None, (
                    "A harvest source with this URL already exists "
                    f"(source ID: {conflict.id}). "
                    "Use a different URL or edit the existing source."
                )

        try:
            source = self.db.get(HarvestSource, source_id)
            for key, value in updates.items():
                if hasattr(source, key):
                    setattr(source, key, value)
                else:
                    logger.warning(
                        "Warning: non-existing field '%s' in HarvestSource", key
                    )
            self.db.commit()
            return source, None

        except NoResultFound:
            self.db.rollback()
            return None, "Harvest source not found."

        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()
            return None, self.harvest_source_save_error_message(e)

    def set_harvest_source_lock(self, source_id, locked):
        """Serialize a lock change with harvest queuing and starting."""
        try:
            source = (
                self.db.query(HarvestSource)
                .filter(HarvestSource.id == source_id)
                .with_for_update(of=HarvestSource)
                .one_or_none()
            )
            if source is None:
                self.db.rollback()
                return None
            source.is_locked = locked
            self.db.commit()
            return source
        except Exception:
            self.db.rollback()
            raise

    def can_archive_harvest_source(self, source_id, archive_job_id=None):
        """Return whether a harvest source may be archived.

        Archiving purges every harvest record, and dataset.harvest_record_id
        cascades, so any dataset Clear left behind must block it. Active jobs
        block it too, since they would write records into the purged source;
        ``archive_job_id`` is the archive job itself and doesn't count.

        Returns:
            tuple[bool, str | None, int]: ``(ok, message, status)``.
            When ``ok`` is True, ``message`` is None and ``status`` is 200.
            When ``ok`` is False, ``message`` explains why and ``status`` is
            404 (missing) or 409 (live records, datasets, or an active job).
        """
        source = self.db.get(HarvestSource, source_id)
        if source is None:
            return False, "Harvest source not found", 404

        record_count = self.get_latest_harvest_records_by_source_orm(
            source_id, synced=True, count=True
        )
        if record_count:
            return (
                False,
                f"Failed: {record_count} records in the Harvest source, please clear it first.",
                409,
            )

        dataset_count = (
            self.db.query(Dataset).filter_by(harvest_source_id=source_id).count()
        )
        if dataset_count:
            return (
                False,
                f"Failed: {dataset_count} datasets in the Harvest source, please clear it first.",
                409,
            )

        has_active_job = self.db.query(
            exists().where(
                HarvestJob.harvest_source_id == source_id,
                HarvestJob.status.in_(ACTIVE_JOB_STATUSES),
                HarvestJob.id != archive_job_id,
            )
        ).scalar()
        if has_active_job:
            return (
                False,
                "Failed: the Harvest source has a queued or running job, "
                "wait for it to finish.",
                409,
            )

        return True, None, 200

    def queue_harvest_source_archive(self, source_id, user_email):
        """Queue an archive job for a harvest source.

        Purging a large source outlasts a web request, so the purge runs as an
        ``archive`` job. The archive checks run here so the user hears about
        a refusal right away; the requester is kept in ``archived_by`` until
        the job marks the source archived.

        Returns:
            tuple[HarvestJob | None, str, int]: ``(job, message, status)`` -
            the queued job with 202, or None with the refusal message and
            status.
        """
        try:
            source = (
                self.db.query(HarvestSource)
                .filter(HarvestSource.id == source_id)
                .populate_existing()
                .with_for_update(of=HarvestSource)
                .one_or_none()
            )
            if source is not None and source.is_archived:
                self.db.commit()
                return None, "Harvest source is already archived", 409
            ok, message, status = self.can_archive_harvest_source(source_id)
            if not ok:
                self.db.commit()
                return None, message, status

            source.archived_by = user_email
            job = HarvestJob(
                harvest_source_id=source_id, status="new", job_type="archive"
            )
            self.db.add(job)
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise

        return job, f"Queued archive job {job.id} for harvest source {source_id}", 202

    def archive_harvest_source(self, source_id, user_email, archive_job_id=None):
        """Archive a harvest source and purge its record data.

        The source must be cleared first. Deletes every harvest record and
        record error for the source to free database space, flags its jobs
        archived, then marks the source archived and locked, all in one
        transaction. Jobs, their summary counts, and job errors are kept as
        history.

        Args:
            source_id: ID of the harvest source to archive
            user_email: Email of the user performing the archive operation
            archive_job_id: ID of the archive job running this, if any

        Returns:
            tuple[str, int]: ``(message, status)`` - success message with 200,
            or error message with appropriate status code
        """
        try:
            source = (
                self.db.query(HarvestSource)
                .filter(HarvestSource.id == source_id)
                .populate_existing()
                .with_for_update(of=HarvestSource)
                .one_or_none()
            )
            ok, message, status = self.can_archive_harvest_source(
                source_id, archive_job_id
            )
            if not ok:
                self.db.commit()
                return message, status

            self._purge_harvest_source_records(source_id)
            self.db.query(HarvestJob).filter(
                HarvestJob.harvest_source_id == source_id,
                HarvestJob.id != archive_job_id,
            ).update({"is_archived": True}, synchronize_session=False)
            source.is_archived = True
            source.is_locked = True
            source.archived_at = datetime.now(timezone.utc)
            source.archived_by = user_email
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise

        return (
            f"Archived harvest source with ID:{source_id} successfully",
            200,
        )

    def _purge_harvest_source_records(self, source_id):
        source_job_ids = select(HarvestJob.id).where(
            HarvestJob.harvest_source_id == source_id
        )
        self.db.query(HarvestRecordError).filter(
            HarvestRecordError.harvest_job_id.in_(source_job_ids)
        ).delete(synchronize_session=False)
        self.db.query(HarvestRecord).filter(
            HarvestRecord.harvest_source_id == source_id
        ).delete(synchronize_session=False)

    def unarchive_harvest_source(self, source_id):
        """Unarchive a harvest source, restoring it to active status.

        Archiving purged the source's harvest records, so none are restored;
        the next harvest recreates them. Job history remains accessible.

        Args:
            source_id: ID of the harvest source to unarchive

        Returns:
            tuple[str, int]: ``(message, status)`` - success message with 200,
            or error message with appropriate status code
        """
        source = self.db.get(HarvestSource, source_id)
        if source is None:
            return "Harvest source not found", 404

        if not source.is_archived:
            return "Harvest source is not archived", 400

        source.is_archived = False
        source.is_locked = False
        source.archived_at = None
        source.archived_by = None

        self.db.commit()

        return (
            f"Unarchived harvest source with ID:{source_id} successfully",
            200,
        )

    ## HARVEST JOB
    def add_harvest_job(self, job_data):
        try:
            new_job = HarvestJob(**job_data)
            self.db.add(new_job)
            self.db.commit()
            self.db.refresh(new_job)
            return new_job
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()
            return None

    def enqueue_harvest_job_if_idle(
        self,
        source_id,
        job_type="harvest",
        *,
        next_run=None,
        require_due=False,
        job_data=None,
        expected_latest_job_id=None,
    ):
        """Queue one job per source, serializing competing requests on its row.

        Return (new_job, active_job). Both are None if a scheduled source is no
        longer due. The source lock covers the active-job check and insertion;
        task launch happens after this transaction commits.
        """
        try:
            if job_data is not None and job_data.get("harvest_source_id") != source_id:
                raise ValueError("Job source does not match the requested source")
            source = (
                self.db.query(HarvestSource)
                .filter(HarvestSource.id == source_id)
                .populate_existing()
                .with_for_update(of=HarvestSource)
                .one_or_none()
            )
            if source is None:
                raise ValueError(f"Harvest source {source_id} not found")

            effective_type = (
                job_data.get("job_type", job_type) if job_data else job_type
            )
            if source.is_locked and effective_type in JOB_TYPES_BLOCKED_BY_SOURCE_LOCK:
                self.db.commit()
                raise HarvestSourceLockedError(source_id)

            if expected_latest_job_id is not None:
                latest = self.get_latest_harvest_job_for_source(source_id)
                # The linked job must still be this source's latest job; a
                # newer job makes the link stale while that job exists.
                # Only a finished job (complete or error) with a recorded
                # finish time can authorize another harvest.
                if (
                    latest is None
                    or latest.id != expected_latest_job_id
                    or latest.status not in ("complete", "error")
                    or latest.date_finished is None
                ):
                    self.db.commit()
                    raise StaleReharvestLinkError(source_id)

            active_job = self.get_active_harvest_job_for_source(source_id)
            if active_job:
                self.db.commit()
                return None, active_job

            if require_due and (
                source.frequency == "manual"
                or source.date_next_run is None
                or source.date_next_run > datetime.now()
            ):
                self.db.commit()
                return None, None

            job = (
                HarvestJob(**job_data)
                if job_data is not None
                else HarvestJob(
                    harvest_source_id=source_id,
                    status="new",
                    job_type=job_type,
                    date_created=datetime.now(),
                )
            )
            self.db.add(job)
            if require_due:
                source.date_next_run = next_run
            self.db.commit()
            self.db.refresh(job)
            return job, None
        except HarvestSourceLockedError:
            raise
        except StaleReharvestLinkError:
            raise
        except Exception:
            self.db.rollback()
            raise

    def get_harvest_job(self, job_id):
        return self.db.query(HarvestJob).filter_by(id=job_id).first()

    def get_latest_harvest_job_for_source(self, source_id):
        return (
            self.db.query(HarvestJob)
            .filter(HarvestJob.harvest_source_id == source_id)
            .order_by(HarvestJob.date_created.desc(), HarvestJob.id.desc())
            .first()
        )

    def get_orphaned_harvest_jobs(self) -> List[HarvestJob]:
        """
        Retrieves all harvest jobs that are in progress and
        were created more than one day ago.
        """
        one_day_ago = datetime.now(timezone.utc) - timedelta(days=1)
        started_at = func.coalesce(HarvestJob.date_started, HarvestJob.date_created)
        return (
            self.db.query(HarvestJob)
            .filter(
                HarvestJob.status == "in_progress",
                started_at <= one_day_ago,
            )
            .order_by(HarvestJob.date_created.desc())
            .all()
        )

    def get_first_harvest_job_by_filter(self, filter):
        harvest_job = (
            self.db.query(HarvestJob)
            .filter_by(**filter)
            .order_by(HarvestJob.date_created.desc())
            .first()
        )
        return harvest_job

    def get_harvest_jobs_by_source_id(self, source_id):
        """used by follow-up job helper"""
        harvest_jobs = (
            self.db.query(HarvestJob)
            .filter_by(harvest_source_id=source_id)
            .order_by(HarvestJob.date_created.desc())
            .limit(2)
            .all()
        )
        return harvest_jobs

    def get_in_progress_jobs(self):
        """Get harvest jobs that are in progress."""
        return list(
            self.db.query(HarvestJob).filter(HarvestJob.status == "in_progress")
        )

    def get_new_harvest_jobs_in_past(self, limit=None):
        """Get harvest jobs in the database that need to be run.

        A job that needs to be run has status "new" and a date_created that is
        not in the future. The jobs are returned in ascending order of date_created so
        that the oldest jobs are given first.

        If `limit` is given, it limits the number of returned jobs to at most that
        number. The default is to return all the jobs.
        """
        return (
            self.db.query(HarvestJob)
            .options(lazyload(HarvestJob.source))
            .join(HarvestSource, HarvestJob.harvest_source_id == HarvestSource.id)
            .filter(
                # Compare against the DB's own clock, not the app host's:
                # date_created is set via Postgres statement_timestamp(), and
                # any drift between the app host clock and the DB clock can
                # make a just-created job look like it's "in the future".
                # statement_timestamp() (not now()/transaction_timestamp())
                # re-evaluates per statement, matching the column default.
                HarvestJob.date_created <= func.statement_timestamp(),
                HarvestJob.status == "new",
                HarvestSource.is_locked.is_(False)
                | (~HarvestJob.job_type.in_(JOB_TYPES_BLOCKED_BY_SOURCE_LOCK)),
            )
            .order_by(asc(HarvestJob.date_created))
            .with_for_update(of=HarvestJob, skip_locked=True)
            .limit(limit)
            .all()
        )

    def get_queued_harvest_jobs_for_source(self, source_id):
        """Return status=new jobs for a source, if any."""
        return (
            self.db.query(HarvestJob)
            .filter(
                HarvestJob.harvest_source_id == source_id,
                HarvestJob.status == "new",
            )
            .all()
        )

    def get_active_harvest_job_for_source(self, source_id):
        """Return a new or in_progress job for the source, if one exists."""
        return (
            self.db.query(HarvestJob)
            .filter(
                HarvestJob.harvest_source_id == source_id,
                HarvestJob.status.in_(ACTIVE_JOB_STATUSES),
            )
            .order_by(HarvestJob.date_created.asc())
            .first()
        )

    def get_due_harvest_sources(self):
        """Non-manual sources whose next run is due and that have no active job.

        A source is due when date_next_run is in the past. Empty date_next_run
        is not treated as due (manual sources, or not yet stamped).
        """
        active_job = exists().where(
            HarvestJob.harvest_source_id == HarvestSource.id,
            HarvestJob.status.in_(ACTIVE_JOB_STATUSES),
        )
        return (
            self.db.query(HarvestSource)
            .filter(
                HarvestSource.frequency != "manual",
                HarvestSource.is_locked.is_(False),
                HarvestSource.date_next_run.isnot(None),
                HarvestSource.date_next_run <= datetime.now(),
                ~active_job,
            )
            .order_by(asc(HarvestSource.date_next_run))
            .all()
        )

    def update_harvest_job(self, job_id, updates):
        try:
            job = self.db.get(HarvestJob, job_id)

            for key, value in updates.items():
                if hasattr(job, key):
                    setattr(job, key, value)
                else:
                    logger.warning(
                        "Warning: non-existing field '%s' in HarvestJob", key
                    )

            self.db.commit()
            return job

        except NoResultFound:
            self.db.rollback()
            return None

    def start_harvest_job_if_unlocked(self, job_id, started_at):
        """Claim a queued job only while its source is unlocked."""
        try:
            job = self.get_harvest_job(job_id)
            if job is None:
                self.db.rollback()
                return None
            if job.job_type in JOB_TYPES_BLOCKED_BY_SOURCE_LOCK:
                source = (
                    self.db.query(HarvestSource)
                    .filter(HarvestSource.id == job.harvest_source_id)
                    .populate_existing()
                    .with_for_update(of=HarvestSource)
                    .one()
                )
                if source.is_locked:
                    self.db.commit()
                    raise HarvestSourceLockedError(source.id)

            changed = (
                self.db.query(HarvestJob)
                .filter(HarvestJob.id == job_id, HarvestJob.status == "new")
                .update(
                    {"status": "in_progress", "date_started": started_at},
                    synchronize_session=False,
                )
            )
            if not changed:
                self.db.rollback()
                return None
            self.db.commit()
            return self.get_harvest_job(job_id)
        except HarvestSourceLockedError:
            raise
        except Exception:
            self.db.rollback()
            raise

    def delete_harvest_job(self, job_id):
        job = self.db.get(HarvestJob, job_id)
        if job is None:
            return f"Harvest job {job_id} not found"
        self.db.delete(job)
        self.db.commit()
        return "Harvest job deleted successfully", 200

    ## HARVEST ERROR
    def add_harvest_job_error(self, error_data: dict):
        try:
            new_error = HarvestJobError(**error_data)
            self.db.add(new_error)
            self.db.commit()
            self.db.refresh(new_error)
            return new_error
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()
            return None

    def add_harvest_record_error(self, error_data: dict):
        try:
            new_error = HarvestRecordError(**error_data)
            self.db.add(new_error)
            self.db.commit()
            self.db.refresh(new_error)
            self._mirror_current_record_issue(new_error)
            return new_error
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()
            return None

    def add_harvest_record_errors(
        self, error_rows: list[dict], mirror: bool = True
    ) -> list[dict]:
        """Insert several errors in one commit, then mirror them in one more.

        Same end state as calling add_harvest_record_error for each row, with
        two commits in total instead of two per row. If the batch fails, rows
        are retried one at a time so one bad row doesn't drop the rest. Pass
        mirror=False when sync_current_record_issues is about to rebuild the
        record's current issues anyway. Returns the rows that were stored.
        """
        issues = [
            {"id": str(uuid.uuid4()), "date_created": datetime.now(timezone.utc), **row}
            for row in error_rows
        ]
        try:
            self.db.add_all(HarvestRecordError(**issue) for issue in issues)
            self.db.commit()
            stored = issues
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()
            stored = []
            for issue in issues:
                try:
                    self.db.add(HarvestRecordError(**issue))
                    self.db.commit()
                    stored.append(issue)
                except Exception as row_error:
                    logger.error("Error: %s", row_error)
                    self.db.rollback()
        if mirror:
            self.mirror_current_record_issues(stored)
        return stored

    def _mirror_current_record_issue(self, error: HarvestRecordError) -> None:
        self.mirror_current_record_issues(
            [
                {
                    "id": error.id,
                    "harvest_record_id": error.harvest_record_id,
                    "severity": error.severity,
                    "type": error.type,
                    "date_created": error.date_created,
                }
            ]
        )

    def mirror_current_record_issues(self, issues: list[dict]) -> None:
        """Keep harvest_record_current_issue in sync as errors are written,
        rather than waiting on the full resync in sync_current_record_issues.
        Takes plain values so callers don't reload expired error rows.
        """
        records = {}
        try:
            for issue in issues:
                record_id = issue["harvest_record_id"]
                if not record_id:
                    continue
                if record_id not in records:
                    records[record_id] = self.db.get(HarvestRecord, record_id)
                record = records[record_id]
                if record is None:
                    continue
                self.db.add(
                    HarvestRecordCurrentIssue(
                        id=issue["id"],
                        harvest_source_id=record.harvest_source_id,
                        record_type=record.record_type,
                        identifier=record.identifier,
                        harvest_record_id=record_id,
                        severity=issue["severity"],
                        type=issue["type"],
                        date_created=issue["date_created"],
                    )
                )
            self.db.commit()
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()

    def get_harvest_job_errors_by_job(self, job_id: str) -> list[HarvestJobError]:
        job = self.get_harvest_job(job_id)
        return [error for error in job.errors or []]

    def get_harvest_record_errors_by_job_for_view(
        self, job_id: str, severity=None, **kwargs
    ):
        """
        groups issues (errors and warnings) by harvest_record_id, so the view
        renders one card per record. Within a record, issues are further
        grouped by type, with same-type messages combined into a list.

        Pagination operates on distinct record count, not row count, so it's
        a two-step query: first page the distinct harvest_record_ids, then
        fetch and group all issue rows for just that page's records.

        severity defaults to None to include all issues (errors and warnings).
        Pass severity="error" or severity="warning" to narrow the returned rows.
        """
        record_ids_q = self.db.query(
            HarvestRecordError.harvest_record_id.label("harvest_record_id"),
            func.min(HarvestRecordError.date_created).label("first_seen"),
        ).filter(HarvestRecordError.harvest_job_id == job_id)
        if severity is not None:
            record_ids_q = record_ids_q.filter(HarvestRecordError.severity == severity)
        record_ids_q = record_ids_q.group_by(HarvestRecordError.harvest_record_id)

        if kwargs.get("count") is True:
            return self.db.query(record_ids_q.subquery())

        per_page = kwargs.get("per_page") or PAGINATE_ENTRIES_PER_PAGE
        page = kwargs.get("page") or PAGINATE_START_PAGE
        page_ids_rows = (
            record_ids_q.order_by("first_seen", "harvest_record_id")
            .limit(per_page)
            .offset(page * per_page)
            .all()
        )
        page_ids = [row.harvest_record_id for row in page_ids_rows]
        first_seen_by_id = {
            row.harvest_record_id: row.first_seen for row in page_ids_rows
        }
        if not page_ids:
            return []

        issues_q = (
            self.db.query(
                HarvestRecordError.harvest_record_id.label("harvest_record_id"),
                HarvestRecordError.type.label("type"),
                HarvestRecordError.severity.label("severity"),
                func.array_agg(HarvestRecordError.message).label("messages"),
                HarvestRecord.identifier.label("identifier"),
                HarvestRecord.record_type.label("record_type"),
                func.coalesce(
                    cast(HarvestRecord.source_transform, Text), HarvestRecord.source_raw
                ).label("title_source"),
            )
            .outerjoin(
                HarvestRecord, HarvestRecord.id == HarvestRecordError.harvest_record_id
            )
            .filter(HarvestRecordError.harvest_job_id == job_id)
        )
        record_ids = [record_id for record_id in page_ids if record_id is not None]
        record_filter = HarvestRecordError.harvest_record_id.in_(record_ids)
        if None in page_ids:
            record_filter = or_(
                record_filter, HarvestRecordError.harvest_record_id.is_(None)
            )
        issues_q = issues_q.filter(record_filter)
        if severity is not None:
            issues_q = issues_q.filter(HarvestRecordError.severity == severity)
        issues_q = issues_q.group_by(
            HarvestRecordError.harvest_record_id,
            HarvestRecordError.type,
            HarvestRecordError.severity,
            HarvestRecord.identifier,
            HarvestRecord.record_type,
            HarvestRecord.source_transform,
            HarvestRecord.source_raw,
        ).order_by(HarvestRecordError.harvest_record_id, HarvestRecordError.type)

        records_by_id = {}
        for row in issues_q.all():
            record = records_by_id.setdefault(
                row.harvest_record_id,
                {
                    "harvest_record_id": row.harvest_record_id,
                    "identifier": row.identifier,
                    "record_type": row.record_type,
                    "title_source": row.title_source,
                    "date_created": first_seen_by_id[row.harvest_record_id],
                    "issues": [],
                },
            )
            record["issues"].append(
                {
                    "type": row.type,
                    "severity": row.severity,
                    "messages": row.messages,
                }
            )

        return [records_by_id[record_id] for record_id in page_ids]

    @count
    @paginate
    def get_harvest_record_errors_by_job(self, job_id: str, severity=None, **kwargs):
        """
        Retrieves harvest record errors for a given job.

        This function fetches all harvest record errors that belong to a specified job,
        and joins them with their harvest record, if one exists.
        The query returns a tuple containing:
            - HarvestRecordError object
            - identifier (retrieved from HarvestRecord, can be None)
            - source_raw (retrieved from HarvestRecord, containing 'title', can be None)

        Or a tuple containing:
            - Harvest record error values (not as a HarvestRecordError object)
            - identifier (retrieved from HarvestRecord, can be None)
            - source_raw (retrieved from HarvestRecord, containing 'title', can be None)

        severity filters the returned rows. It defaults to None to return all
        issues (errors and warnings). Pass severity="error" or
        severity="warning" to narrow the returned rows.

        Returns:
            Query: A SQLAlchemy Query object that, when executed, yields tuples of:
                (HarvestRecordError, identifier, source_raw).
        """
        query = (
            self.db.query(
                HarvestRecordError, HarvestRecord.identifier, HarvestRecord.source_raw
            )
            .outerjoin(
                HarvestRecord, HarvestRecord.id == HarvestRecordError.harvest_record_id
            )
            .filter(HarvestRecordError.harvest_job_id == job_id)
            # explicit order, not implicit index-scan order: callers (e.g.
            # tests asserting error insertion order) depend on a stable
            # ordering that must not shift when the query plan changes.
            .order_by(HarvestRecordError.date_created, HarvestRecordError.id)
        )

        if severity is not None:
            query = query.filter(HarvestRecordError.severity == severity)

        for_view = kwargs.get("for_view", False)
        if for_view:
            return self.get_harvest_record_errors_by_job_for_view(
                job_id, severity=severity, **kwargs
            )

        return query

    def get_harvest_record_issues(self, job_id: str, **kwargs):
        """Retrieve all harvest record issues (errors and warnings) for a job.

        This is a convenience wrapper over get_harvest_record_errors_by_job with
        severity=None. It returns the same tuple shape and honors the same
        count/pagination kwargs.
        """
        return self.get_harvest_record_errors_by_job(job_id, severity=None, **kwargs)

    def stream_harvest_record_errors_by_job(self, job_id: str, batch_size=1000):
        """
        Stream record errors for CSV export without OFFSET pagination.
        """
        query = text("""
            SELECT
                harvest_record_error.id,
                harvest_record.identifier,
                CASE
                    WHEN left(ltrim(harvest_record.source_raw), 1) IN ('{', '[')
                    THEN harvest_record.source_raw
                    ELSE NULL
                END AS source_raw,
                harvest_record_error.harvest_record_id,
                harvest_record_error.type,
                harvest_record_error.severity,
                harvest_record_error.message,
                harvest_record_error.date_created
            FROM harvest_record_error
            LEFT OUTER JOIN harvest_record
                ON harvest_record.id = harvest_record_error.harvest_record_id
            WHERE harvest_record_error.harvest_job_id = :job_id
        """)
        return (
            self.db.execute(query, {"job_id": job_id}).mappings().yield_per(batch_size)
        )

    def get_harvest_error(self, error_id: str) -> dict:
        # A harvest_record_current_issue row always shares its id with the
        # harvest_record_error row it mirrors (enforced by FK), so
        # record_query below also covers ids that originated as a current
        # issue; a separate HarvestRecordCurrentIssue lookup would never
        # find anything record_query didn't already find.
        job_query = self.db.query(HarvestJobError).filter_by(id=error_id).first()
        record_query = self.db.query(HarvestRecordError).filter_by(id=error_id).first()
        if job_query is not None:
            return job_query
        elif record_query is not None:
            return record_query
        else:
            return None

    def get_harvest_record_errors_by_record(self, record_id: str, severity="error"):
        """Retrieve harvest record errors for a given record.

        severity defaults to "error" to preserve existing behavior; pass
        severity=None to return all issues (errors and warnings).
        """
        errors = self.db.query(HarvestRecordError).filter_by(
            harvest_record_id=record_id
        )
        if severity is not None:
            errors = errors.filter_by(severity=severity)
        return [err for err in errors or []]

    def get_record_errors_summary_by_job(self, job_id: str):
        """Get a summary of all record issues for this job, grouped by severity."""
        query = (
            self.db.query(
                HarvestRecordError.severity,
                HarvestRecordError.type,
                func.count(),
            )
            .where(HarvestRecordError.harvest_job_id == job_id)
            .group_by(HarvestRecordError.severity, HarvestRecordError.type)
            .order_by(HarvestRecordError.severity, HarvestRecordError.type)
        )
        return [
            {"severity": severity, "type": error_type, "count": error_count}
            for severity, error_type, error_count in query
        ]

    def get_record_error_messages_summary_by_job(self, job_id: str, limit: int = 50000):
        """
        Get a summary of all record issues for this job, grouped by severity,
        type, and exact message, for field-level grouping in the harvest
        source report.
        """
        query = (
            self.db.query(
                HarvestRecordError.severity,
                HarvestRecordError.type,
                HarvestRecordError.message,
                func.count(),
            )
            .where(HarvestRecordError.harvest_job_id == job_id)
            .group_by(
                HarvestRecordError.severity,
                HarvestRecordError.type,
                HarvestRecordError.message,
            )
            .order_by(HarvestRecordError.severity, HarvestRecordError.type)
            .limit(limit)
        )
        return [
            (severity, error_type, message, count)
            for severity, error_type, message, count in query
        ]

    ## HARVEST RECORD CURRENT ISSUE
    def sync_current_record_issues(
        self,
        harvest_source_id: str,
        record_type: str,
        identifier: str,
        harvest_record_id: str,
        skip_types: tuple[str, ...] = (),
    ) -> bool:
        """Replace the current-state issues for this identifier with
        whatever harvest_record_id's issues are right now.

        Called once per reprocessed record, after validation has written
        this run's harvest_record_error rows for harvest_record_id. If the
        record now has no issues, this clears any carried-forward ones.

        Issues whose type is in skip_types are neither cleared nor copied,
        for types the caller manages per source rather than per record.

        Returns False on a DB error (and rolls back) instead of raising, so
        callers that process many identifiers in a loop can skip one and
        keep going; callers that need to know should check the return value.
        """
        try:
            stale = self.db.query(HarvestRecordCurrentIssue).filter(
                HarvestRecordCurrentIssue.harvest_source_id == harvest_source_id,
                HarvestRecordCurrentIssue.record_type == record_type,
                HarvestRecordCurrentIssue.identifier == identifier,
            )
            current_errors = select(
                HarvestRecordError.id,
                literal(
                    harvest_source_id, HarvestRecordCurrentIssue.harvest_source_id.type
                ),
                literal(record_type, HarvestRecordCurrentIssue.record_type.type),
                literal(identifier, HarvestRecordCurrentIssue.identifier.type),
                HarvestRecordError.harvest_record_id,
                HarvestRecordError.severity,
                HarvestRecordError.type,
                HarvestRecordError.date_created,
            ).where(HarvestRecordError.harvest_record_id == harvest_record_id)
            if skip_types:
                stale = stale.filter(HarvestRecordCurrentIssue.type.notin_(skip_types))
                current_errors = current_errors.where(
                    HarvestRecordError.type.notin_(skip_types)
                )
            stale.delete(synchronize_session=False)

            # copy rows server-side instead of reading them back first
            self.db.execute(
                insert(HarvestRecordCurrentIssue).from_select(
                    [
                        "id",
                        "harvest_source_id",
                        "record_type",
                        "identifier",
                        "harvest_record_id",
                        "severity",
                        "type",
                        "date_created",
                    ],
                    current_errors,
                )
            )
            self.db.commit()
            return True
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()
            return False

    def clear_current_issues_by_type(
        self, harvest_source_id: str, issue_type: str
    ) -> None:
        """Drop every outstanding issue of one type for a source."""
        try:
            self.db.query(HarvestRecordCurrentIssue).filter_by(
                harvest_source_id=harvest_source_id,
                type=issue_type,
            ).delete(synchronize_session=False)
            self.db.commit()
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()

    def clear_current_issues_missing_from_source(
        self,
        harvest_source_id: str,
        present_keys: set[tuple[str, str]],
        keep_job_id: str,
    ) -> int:
        """Drop current issues for (identifier, record_type) pairs the source no
        longer lists, and return how many pairs were cleared.

        A record that disappears from the source normally loses its issues when
        it's deleted, but only records whose last harvest succeeded are ever
        deleted, so a record that only ever errored would keep its issues
        forever. Issues written by keep_job_id are kept: they come from records
        this job already handled, like ones without a harvestable identifier."""
        issue = HarvestRecordCurrentIssue
        try:
            keys = {
                (identifier, record_type)
                for identifier, record_type in self.db.query(
                    issue.identifier, issue.record_type
                )
                .filter(issue.harvest_source_id == harvest_source_id)
                .distinct()
            }
            # Start from this job's records, not every issue: this runs before
            # records are processed, so the job has written only a few.
            kept = {
                (identifier, record_type)
                for identifier, record_type in self.db.query(
                    issue.identifier, issue.record_type
                )
                .select_from(HarvestRecord)
                .join(issue, issue.harvest_record_id == HarvestRecord.id)
                .filter(
                    HarvestRecord.harvest_job_id == keep_job_id,
                    issue.harvest_source_id == harvest_source_id,
                )
                .distinct()
            }
            stale = keys - present_keys - kept
            # Batched to stay under Postgres's bind-parameter limit: a clear
            # job lists nothing, so every issue on the source is stale.
            for batch in batched(stale, 500):
                self.db.query(issue).filter(
                    issue.harvest_source_id == harvest_source_id,
                    tuple_(issue.identifier, issue.record_type).in_(batch),
                ).delete(synchronize_session=False)
            self.db.commit()
            return len(stale)
        except Exception as e:
            logger.error(
                "Error clearing current issues missing from source %s: %s",
                harvest_source_id,
                e,
            )
            self.db.rollback()
            return 0

    def clear_current_record_issues(
        self, harvest_source_id: str, record_type: str, identifier: str
    ) -> None:
        """Drop the current-state issues for an identifier, e.g. because the
        record was deleted from the source."""
        try:
            self.db.query(HarvestRecordCurrentIssue).filter_by(
                harvest_source_id=harvest_source_id,
                record_type=record_type,
                identifier=identifier,
            ).delete(synchronize_session=False)
            self.db.commit()
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()

    def get_current_record_issues_by_source_for_view(
        self, harvest_source_id: str, severity=None, **kwargs
    ):
        """Current-state version of get_harvest_record_errors_by_job_for_view:
        issues that are true right now for this source, regardless of which
        job (if any) last touched the record. harvest_job_id is always None
        in the returned rows since current-state issues aren't tied to a job.

        See get_harvest_record_errors_by_job_for_view for the two-step
        pagination-by-distinct-record approach this mirrors.
        """
        # harvest_record_id/date_created are denormalized onto
        # HarvestRecordCurrentIssue (kept in sync at write time), so this
        # stage never touches harvest_record_error: that table grows with
        # every job ever run, while a source's current issues stay bounded
        # by its own record count, and this runs on every page view.
        record_ids_q = self.db.query(
            HarvestRecordCurrentIssue.harvest_record_id.label("harvest_record_id"),
            func.min(HarvestRecordCurrentIssue.date_created).label("first_seen"),
        ).filter(HarvestRecordCurrentIssue.harvest_source_id == harvest_source_id)
        if severity is not None:
            record_ids_q = record_ids_q.filter(
                HarvestRecordCurrentIssue.severity == severity
            )
        record_ids_q = record_ids_q.group_by(
            HarvestRecordCurrentIssue.harvest_record_id
        )

        if kwargs.get("count") is True:
            return self.db.query(record_ids_q.subquery())

        per_page = kwargs.get("per_page") or PAGINATE_ENTRIES_PER_PAGE
        page = kwargs.get("page") or PAGINATE_START_PAGE
        page_ids_rows = (
            record_ids_q.order_by("first_seen", "harvest_record_id")
            .limit(per_page)
            .offset(page * per_page)
            .all()
        )
        page_ids = [row.harvest_record_id for row in page_ids_rows]
        first_seen_by_id = {
            row.harvest_record_id: row.first_seen for row in page_ids_rows
        }
        if not page_ids:
            return []

        issues_q = (
            self.db.query(
                HarvestRecordError.harvest_record_id.label("harvest_record_id"),
                HarvestRecordError.type.label("type"),
                HarvestRecordError.severity.label("severity"),
                func.array_agg(HarvestRecordError.message).label("messages"),
                HarvestRecordCurrentIssue.identifier.label("identifier"),
                HarvestRecordCurrentIssue.record_type.label("record_type"),
                func.coalesce(
                    cast(HarvestRecord.source_transform, Text), HarvestRecord.source_raw
                ).label("title_source"),
            )
            .select_from(HarvestRecordCurrentIssue)
            .join(
                HarvestRecordError,
                HarvestRecordError.id == HarvestRecordCurrentIssue.id,
            )
            .outerjoin(
                HarvestRecord, HarvestRecord.id == HarvestRecordError.harvest_record_id
            )
            .filter(HarvestRecordError.harvest_record_id.in_(page_ids))
        )
        if severity is not None:
            issues_q = issues_q.filter(HarvestRecordError.severity == severity)
        issues_q = issues_q.group_by(
            HarvestRecordError.harvest_record_id,
            HarvestRecordError.type,
            HarvestRecordError.severity,
            HarvestRecordCurrentIssue.identifier,
            HarvestRecordCurrentIssue.record_type,
            HarvestRecord.source_transform,
            HarvestRecord.source_raw,
        ).order_by(HarvestRecordError.harvest_record_id, HarvestRecordError.type)

        records_by_id = {}
        for row in issues_q.all():
            record = records_by_id.setdefault(
                row.harvest_record_id,
                {
                    "harvest_record_id": row.harvest_record_id,
                    "identifier": row.identifier,
                    "record_type": row.record_type,
                    "title_source": row.title_source,
                    "date_created": first_seen_by_id[row.harvest_record_id],
                    "issues": [],
                },
            )
            record["issues"].append(
                {
                    "type": row.type,
                    "severity": row.severity,
                    "messages": row.messages,
                }
            )

        return [records_by_id[record_id] for record_id in page_ids]

    @count
    @paginate
    def get_current_record_issues_by_source(
        self, harvest_source_id: str, severity=None, **kwargs
    ):
        """Current-state version of get_harvest_record_errors_by_job: issues
        that are true right now for this source, independent of which job
        last touched each record.
        """
        query = self.db.query(HarvestRecordCurrentIssue).filter(
            HarvestRecordCurrentIssue.harvest_source_id == harvest_source_id
        )

        if severity is not None:
            query = query.filter(HarvestRecordCurrentIssue.severity == severity)

        for_view = kwargs.get("for_view", False)
        if for_view:
            return self.get_current_record_issues_by_source_for_view(
                harvest_source_id, severity=severity, **kwargs
            )

        return query

    def get_record_issues_summary_by_source(self, harvest_source_id: str):
        """Get a summary of all current record issues for this source,
        grouped by severity."""
        # severity/type are denormalized onto HarvestRecordCurrentIssue, so
        # this never has to join harvest_record_error (see
        # get_current_record_issues_by_source_for_view for why that matters).
        query = (
            self.db.query(
                HarvestRecordCurrentIssue.severity,
                HarvestRecordCurrentIssue.type,
                func.count(),
            )
            .where(HarvestRecordCurrentIssue.harvest_source_id == harvest_source_id)
            .group_by(
                HarvestRecordCurrentIssue.severity, HarvestRecordCurrentIssue.type
            )
            .order_by(
                HarvestRecordCurrentIssue.severity, HarvestRecordCurrentIssue.type
            )
        )
        return [
            {"severity": severity, "type": error_type, "count": error_count}
            for severity, error_type, error_count in query
        ]

    def stream_current_record_issues_by_source(
        self, harvest_source_id: str, batch_size=1000
    ):
        """Stream current-state record issues for CSV export without
        OFFSET pagination. See stream_harvest_record_errors_by_job for the
        job-scoped equivalent.
        """
        query = text("""
            SELECT
                harvest_record_error.id,
                harvest_record_current_issue.identifier,
                CASE
                    WHEN left(ltrim(harvest_record.source_raw), 1) IN ('{', '[')
                    THEN harvest_record.source_raw
                    ELSE NULL
                END AS source_raw,
                harvest_record_error.harvest_record_id,
                harvest_record_error.type,
                harvest_record_error.severity,
                harvest_record_error.message,
                harvest_record_error.date_created
            FROM harvest_record_current_issue
            JOIN harvest_record_error
                ON harvest_record_error.id = harvest_record_current_issue.id
            LEFT OUTER JOIN harvest_record
                ON harvest_record.id = harvest_record_error.harvest_record_id
            WHERE harvest_record_current_issue.harvest_source_id = :harvest_source_id
        """)
        return (
            self.db.execute(query, {"harvest_source_id": harvest_source_id})
            .mappings()
            .yield_per(batch_size)
        )

    ## HARVEST RECORD
    def add_harvest_record(self, record_data, reload=True):
        """Insert a harvest record. reload=False skips re-reading the row
        after commit; the returned record is detached and only has the
        values that were passed in plus its id."""
        try:
            new_record = HarvestRecord(**record_data)
            self.db.add(new_record)
            if not reload:
                self.db.flush()
                self.db.expunge(new_record)
                self.db.commit()
                return new_record
            self.db.commit()
            self.db.refresh(new_record)
            return new_record
        except Exception as e:
            logger.error("Write to db error: %s", e)
            self.db.rollback()
            return None

    def update_harvest_record(self, record_id, updates) -> bool:
        """Update columns on one harvest record with a single UPDATE (no
        SELECT first). Returns whether a row was updated."""
        columns = HarvestRecord.__mapper__.column_attrs.keys()
        values = {}
        for key, value in updates.items():
            if key in columns:
                values[key] = value
            else:
                logger.error(f"Non-existing field '{key}' in HarvestRecord")
        if record_id is None or not values:
            return False
        try:
            updated = (
                self.db.query(HarvestRecord)
                .filter(HarvestRecord.id == record_id)
                .update(values)
            )
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise
        return updated > 0

    def delete_harvest_record(
        self, identifier=None, record_id=None, harvest_source_id=None
    ):
        try:
            # delete all versions of the record within the given harvest source
            if harvest_source_id is not None and identifier is not None:
                records = (
                    self.db.query(HarvestRecord)
                    .filter_by(
                        identifier=identifier, harvest_source_id=harvest_source_id
                    )
                    .all()
                )
            # delete this exact one (used with cleaning)
            if record_id is not None:
                records = self.db.query(HarvestRecord).filter_by(id=record_id).all()
            if len(records) == 0:
                logger.warning(
                    f"Harvest records with identifier {identifier} or {record_id} "
                    "not found"
                )
                return
            logger.info(
                f"{len(records)} records with identifier {identifier} or {record_id}\
                  found in datagov-harvest-db"
            )
            for record in records:
                self.db.delete(record)
            self.db.commit()
            return "Harvest record deleted successfully"
        except:  # noqa E722
            self.db.rollback()
            return None

    def get_harvest_record(self, record_id):
        return self.db.query(HarvestRecord).filter_by(id=record_id).first()

    ## DATASETS
    def _apply_popularity_from_view_count(self, dataset: Optional[Dataset]) -> None:
        if dataset is None or not dataset.slug:
            return

        view_count = (
            self.db.query(DatasetViewCount.view_count)
            .filter(DatasetViewCount.dataset_slug == dataset.slug)
            .scalar()
        )
        if view_count is None:
            return

        dataset.popularity = view_count

    def insert_dataset(self, dataset_data: dict):
        slug = dataset_data.get("slug")
        if not slug:
            raise ValueError("dataset_data must include a slug")

        # use a nested transaction so that rollbacks don't rollback
        # the whole session during the pytests and fail
        nested = self.db.begin_nested()
        try:
            dataset = Dataset(**dataset_data)
            # look up popularity inside the INSERT instead of a query per dataset
            dataset.popularity = func.coalesce(
                select(DatasetViewCount.view_count)
                .where(DatasetViewCount.dataset_slug == slug)
                .scalar_subquery(),
                dataset_data["popularity"] if "popularity" in dataset_data else 0,
            )
            self.db.add(dataset)
            self.db.flush()
        except Exception as e:
            nested.rollback()
            logger.error("Error inserting dataset '%s': %s", slug, e)
            raise
        else:
            nested.commit()
            try:
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
            self.db.refresh(dataset)
            return dataset

    def upsert_dataset(self, dataset_data: dict):
        slug = dataset_data.get("slug")
        source_id = dataset_data["harvest_source_id"]

        if not slug:
            raise ValueError("dataset_data must include a slug")

        stmt = insert(Dataset).values(**dataset_data)

        # Ownership fields should never be reassigned in an upsert.
        protected = {
            "id",
            "slug",
            "harvest_source_id",
        }

        update_cols = {
            column: getattr(stmt.excluded, column)
            for column in dataset_data
            if column not in protected
        }
        stmt = stmt.on_conflict_do_update(
            index_elements=[Dataset.slug],
            set_=update_cols,
            where=Dataset.harvest_source_id == source_id,
        ).returning(Dataset.id)

        nested = self.db.begin_nested()
        dataset = None
        try:
            result = self.db.execute(stmt).scalar_one_or_none()
            if result is None:
                logger.warning(
                    f"Slug '{slug}' is owned by another harvest source; "
                    f"attempted source={source_id}"
                )
                return
            self.db.flush()
            dataset = self.get_dataset_by_slug(slug)
            self._apply_popularity_from_view_count(dataset)
        except Exception as e:
            nested.rollback()
            logger.error("Error upserting dataset '%s': %s", slug, e)
            raise
        else:
            nested.commit()
            try:
                self.db.commit()
            except Exception:
                self.db.rollback()
                raise
            if dataset is None:
                dataset = self.get_dataset_by_slug(slug)
            if dataset is not None:
                self.db.refresh(dataset)
            return dataset

    def delete_dataset_by_slug(self, slug: str) -> bool:
        """Delete a dataset by slug.

        Returns True if deleted, False if slug is falsy or dataset not found.
        On unexpected errors the transaction is rolled back and the exception is raised.
        """
        if not slug:
            return False

        try:
            dataset = self.get_dataset_by_slug(slug)
            if dataset is None:
                return False

            self.db.delete(dataset)
            self.db.commit()
            return True
        except Exception as e:
            logger.error("Error deleting dataset '%s': %s", slug, e)
            self.db.rollback()
            raise

    def get_dataset_by_slug(self, slug: str):
        if not slug:
            return None
        return self.db.query(Dataset).filter_by(slug=slug).first()

    def update_dataset_slug(
        self, dataset_id: str, new_slug: str
    ) -> (
        tuple[Dataset, bool, None] | tuple[Dataset, bool, str] | tuple[None, bool, str]
    ):
        """
        Update the slug of a dataset by its ID.

        Returns a `(dataset, os_synced, error)` 3-tuple so callers have full
        visibility into what happened at each layer:

        `(dataset, True,  None)`  — DB committed and OpenSearch reindexed.
        `(dataset, False, str)`   — DB committed; OpenSearch error in `error`.
        `(None,    False, str)`   — DB commit failed; error message in `error`.

        The two operations are kept in separate try/except blocks so that an
        OpenSearch failure never rolls back an already-committed slug change.
        """
        if not dataset_id or not new_slug:
            raise ValueError("dataset_id and new_slug are required")

        try:
            dataset = self.db.get(Dataset, dataset_id)
            if dataset is None:
                return None, False, f"Dataset '{dataset_id}' not found."
            dataset.slug = new_slug
            self.db.commit()
            self.db.refresh(dataset)
        except Exception as e:
            logger.error("Error updating dataset slug for '%s': %s", dataset_id, e)
            self.db.rollback()
            return None, False, str(e)

        try:
            # imported lazily: database.interface is imported by harvester/__init__.py,
            # and search.client/search.writer are plain top-level modules, so this
            # avoids a needless module-level dependency for the one method that uses it.
            from search.client import OpenSearchClient
            from search.writer import OpenSearchWriter

            os_client = OpenSearchClient.from_environment()
            client = OpenSearchWriter(os_client)

            succeeded, failed, errors = client.index_datasets([dataset])
            if failed or errors:
                error_msg = f"OpenSearch reindex reported {failed} failure(s): {errors}"
                logger.error(
                    "OpenSearch reindex reported failures for dataset '%s': %s",
                    dataset_id,
                    errors,
                )
                return dataset, False, error_msg
        except Exception as e:
            logger.exception(
                "Exception occurred while reindexing dataset '%s' in OpenSearch",
                dataset_id,
            )
            return dataset, False, str(e)

        return dataset, True, None

    @count
    @paginate
    def get_datasets_by_source(self, source_id: str, **kwargs):
        """
        Get datasets for a harvest source with optional pagination and counting.
        """
        return (
            self.db.query(Dataset)
            .filter(Dataset.harvest_source_id == source_id)
            .order_by(Dataset.last_harvested_date.desc().nullslast())
        )

    def get_missing_or_outdated_dataset_count_and_sample(self):
        """
        calculate the number of missing or outdated datasets. "missing" is when
        there's a successful harvest record but no dataset. "outdated" is when
        an older version of a harvest record is used as the dataset when a newer successful
        one exists

        scoped to record_type == "dataset": other types never get a dataset
        row, so they'd otherwise show up as permanently "missing".

        context: https://github.com/GSA/data.gov/issues/5883
        """

        subq = (
            self.db.query(HarvestRecord)
            .filter(
                HarvestRecord.status == "success",
                HarvestRecord.record_type == "dataset",
            )
            .order_by(
                HarvestRecord.identifier,
                HarvestRecord.harvest_source_id,
                desc(HarvestRecord.date_created),
            )
            .distinct(
                HarvestRecord.identifier,
                HarvestRecord.harvest_source_id,
            )
            .subquery()
        )

        sq = aliased(HarvestRecord, subq)

        missing_record_ids_query = (
            self.db.query(sq.id)
            .filter(sq.action != "delete")
            .filter(~exists().where(Dataset.harvest_record_id == sq.id))
        )

        # (total missing/outdated count, first 10 records as sample)
        return (
            missing_record_ids_query.count(),
            missing_record_ids_query.limit(10).all(),
        )

    def get_all_outdated_records(self, days=365, source_id=None):
        """
        gets all outdated versions of records older than [days] ago
        for all harvest sources. "outdated" simply means not the latest
        or the opposite of 'get_latest_harvest_records_by_source'
        """

        old_records_query = self.db.query(HarvestRecord).filter(
            func.extract("days", (func.now() - HarvestRecord.date_created)) > days
        )

        queries = [HarvestRecord.status == "success"]

        if source_id is not None:
            queries.append(HarvestRecord.harvest_source_id == source_id)

        subq = (
            self.db.query(HarvestRecord)
            .filter(*queries)
            .order_by(
                HarvestRecord.identifier,
                HarvestRecord.harvest_source_id,
                HarvestRecord.record_type,
                desc(HarvestRecord.date_created),
            )
            .distinct(
                HarvestRecord.identifier,
                HarvestRecord.harvest_source_id,
                HarvestRecord.record_type,
            )
            .subquery()
        )

        sq_alias = aliased(HarvestRecord, subq)
        latest_successful_records_query = self.db.query(sq_alias).filter(
            sq_alias.action != "delete"
        )

        return old_records_query.except_all(latest_successful_records_query).all()

    @count_wrapper
    @count
    def get_latest_harvest_records_by_source_orm(
        self, source_id, include_slug=False, **kwargs
    ):
        """Get latest records for each harvest source

        :param string source_id - id for harvest source
        :param bool synced - only return records with ckan_id

        dedups on (identifier, record_type) so a Dataset and a DataService
        sharing an identifier don't collide.
        """
        # datetimes are returned as datetime objs not strs
        queries = [
            HarvestRecord.status == "success",
            HarvestRecord.harvest_source_id == source_id,
        ]

        if kwargs.get("count") is True:
            subq = (
                self.db.query(
                    HarvestRecord.identifier,
                    HarvestRecord.record_type,
                    HarvestRecord.action,
                )
                .filter(*queries)
                .order_by(
                    HarvestRecord.identifier,
                    HarvestRecord.record_type,
                    desc(HarvestRecord.date_created),
                )
                .distinct(HarvestRecord.identifier, HarvestRecord.record_type)
                .subquery()
            )
            return self.db.query(subq.c.identifier).filter(subq.c.action != "delete")

        return self._latest_harvest_records_query(queries, include_slug)

    def _latest_harvest_records_query(self, queries, include_slug):
        subq = (
            self.db.query(HarvestRecord)
            .filter(*queries)
            .order_by(
                HarvestRecord.identifier,
                HarvestRecord.record_type,
                desc(HarvestRecord.date_created),
            )
            .distinct(HarvestRecord.identifier, HarvestRecord.record_type)
            .subquery()
        )
        sq_alias = aliased(HarvestRecord, subq)

        columns = [
            sq_alias.identifier,
            sq_alias.record_type,
            sq_alias.source_hash,
            sq_alias.ckan_id,
            sq_alias.date_created,
            sq_alias.date_finished,
            sq_alias.id,
            sq_alias.action,
            sq_alias.parent_identifier,
        ]

        query = self.db.query(*columns).filter(sq_alias.action != "delete")

        if include_slug:
            query = query.add_columns(Dataset.slug.label("dataset_slug")).outerjoin(
                Dataset,
                Dataset.harvest_record_id == sq_alias.id,
            )

        return query

    def get_latest_harvest_record_attempts_by_source(self, source_id):
        """Get the latest harvest_record per (identifier, record_type) for
        this source, regardless of status.

        Unlike get_latest_harvest_records_by_source_orm, which is scoped to
        status='success' records only (dataset-eligible), this includes a
        record whose most recent attempt errored -- matching what
        sync_current_issues() does live during harvest(), which mirrors
        whatever a record's latest attempt wrote regardless of outcome.
        Used by the harvest_record_current_issue backfill.
        """
        subq = (
            self.db.query(HarvestRecord)
            .filter(HarvestRecord.harvest_source_id == source_id)
            .order_by(
                HarvestRecord.identifier,
                HarvestRecord.record_type,
                desc(HarvestRecord.date_created),
            )
            .distinct(HarvestRecord.identifier, HarvestRecord.record_type)
            .subquery()
        )
        sq_alias = aliased(HarvestRecord, subq)
        return (
            self.db.query(sq_alias.identifier, sq_alias.record_type, sq_alias.id)
            .filter(sq_alias.action != "delete")
            .all()
        )

    def get_latest_harvest_records_by_source(self, source_id):
        return [
            dict(row._mapping)
            for row in self.get_latest_harvest_records_by_source_orm(
                source_id, include_slug=True
            )
        ]

    def query_geo_from_string(self, location_name, literal=False):
        """get_geo_from_string without the error handling: raises on a
        database error, so callers can tell a failure from "not found"."""
        if literal:
            location_name = re.sub(r"([\\%_])", r"\\\1", location_name)
        return (
            self.db.query(func.ST_AsGeoJSON(Locations.the_geom))
            .filter(Locations.display_name.ilike(f"%{location_name}%", escape="\\"))
            .scalar()
        )

    def iter_latest_harvest_records_by_source(self, source_id, batch_size=10000):
        """Same rows as get_latest_harvest_records_by_source, streamed in
        batches so a large source never holds every row at once."""
        query = self._latest_harvest_records_query(
            [
                HarvestRecord.status == "success",
                HarvestRecord.harvest_source_id == source_id,
            ],
            include_slug=True,
        ).yield_per(batch_size)
        # Closing the server-side cursor doesn't end the transaction, which
        # otherwise stays idle for the whole external download.
        try:
            for row in query:
                yield dict(row._mapping)
        except Exception:
            self.db.rollback()
            raise
        finally:
            self.db.commit()

    def get_geo_from_string(self, location_name, literal=False):
        """get a geometry from the locations table using the location name
        (e.g. California, New York). With literal=True, % _ and \\ in the name
        are matched as plain characters instead of ILIKE wildcards."""
        try:
            return self.query_geo_from_string(location_name, literal)
        except Exception as e:
            logger.error(
                'Error querying "{}" locations table {}'.format(location_name, e)
            )
            return None

    def close(self):
        if hasattr(self.db, "remove"):
            self.db.remove()
        elif hasattr(self.db, "close"):
            self.db.close()

    # User management
    def add_user(self, usr_data):
        try:
            if not usr_data["email"].endswith(".gov"):
                return False, "Error: Email address must be a .gov address."

            existing_user = (
                self.db.query(HarvestUser).filter_by(email=usr_data["email"]).first()
            )

            if existing_user:
                return False, "User with this email already exists."

            new_user = HarvestUser(**usr_data)
            self.db.add(new_user)
            self.db.commit()
            self.db.refresh(new_user)
            return True, new_user
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()
            return False, "An error occurred while adding the user."

    def list_users(self):
        try:
            return self.db.query(HarvestUser).all()
        except Exception as e:
            logger.error("Error: %s", e)
            return []

    def remove_user(self, email):
        try:
            user = self.db.query(HarvestUser).filter_by(email=email).first()
            if user:
                self.db.delete(user)
                self.db.commit()
                return True
            return False
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()
            return False

    def verify_user(self, usr_data):
        try:
            user_by_ssoid = (
                self.db.query(HarvestUser).filter_by(ssoid=usr_data["ssoid"]).first()
            )
            if user_by_ssoid:
                if user_by_ssoid.email == usr_data["email"]:
                    return True
                else:
                    return False
            else:
                user_by_email = (
                    self.db.query(HarvestUser)
                    .filter_by(email=usr_data["email"])
                    .first()
                )
                if user_by_email:
                    user_by_email.ssoid = usr_data["ssoid"]
                    self.db.commit()
                    self.db.refresh(user_by_email)
                    return True
            return False
        except Exception as e:
            logger.error("Error: %s", e)
            return False

    def set_local_statement_timeout(self, timeout_ms):
        """SET LOCAL ends with the transaction, so it can't leak onto pooled connections."""
        self.db.execute(text(f"SET LOCAL statement_timeout = {int(timeout_ms)}"))

    #### PAGINATED QUERIES ####
    @count
    @paginate
    def pget_db_query(self, model=None, facets="", order_by="asc", **kwargs):
        model_map = {
            "organizations": Organization,
            "harvest_sources": HarvestSource,
            "harvest_records": HarvestRecord,
            "harvest_jobs": HarvestJob,
            "harvest_job_errors": HarvestJobError,
            "harvest_record_errors": HarvestRecordError,
        }
        model_class = model_map.get(model)
        if model_class is None:
            return f"Incorrect model arg {model}", 400

        facet_list = HarvesterDBInterface.query_filter_builder(model_class, facets)

        order_by_val = order_by_helper(model_class, order_by)

        model_data = self.get_model_fields_by_filter(
            model_class, kwargs.get("fields_filter")
        )

        return (
            self.db.query(model_class)
            .options(load_only(*model_data))
            .filter(*facet_list)
            .order_by(order_by_val)
        )

    #### FILTERED BUILDER QUERIES ####
    def pget_organizations(self, facets="", **kwargs):
        return self.pget_db_query(model="organizations", facets=facets, **kwargs)

    def pget_harvest_sources(self, facets="", **kwargs):
        return self.pget_db_query(model="harvest_sources", facets=facets, **kwargs)

    def pget_harvest_records(self, facets="", order_by="asc", **kwargs):
        return self.pget_db_query(
            model="harvest_records", facets=facets, order_by=order_by, **kwargs
        )

    def pget_harvest_jobs(self, facets="", order_by="asc", **kwargs):
        return self.pget_db_query(
            model="harvest_jobs", facets=facets, order_by=order_by, **kwargs
        )

    def pget_harvest_job_errors(self, facets="", order_by="asc", **kwargs):
        return self.pget_db_query(
            model="harvest_job_errors", facets=facets, order_by=order_by, **kwargs
        )

    def pget_harvest_record_errors(
        self, facets="", order_by="asc", severity="error", **kwargs
    ):
        """Paged harvest record errors.

        severity defaults to "error" to preserve existing behavior; pass
        severity=None to return all issues (errors and warnings).
        """
        if severity is not None:
            severity_facet = f"severity eq {severity}"
            facets = f"{facets},{severity_facet}" if facets else severity_facet
        return self.pget_db_query(
            model="harvest_record_errors", facets=facets, order_by=order_by, **kwargs
        )

    def get_harvest_records_by_job(self, job_id, facets="", order_by="asc", **kwargs):
        facet_string = f"harvest_job_id eq {job_id}"
        if facets:
            facet_string += "," + facets
        return self.pget_db_query(
            model="harvest_records", facets=facet_string, order_by=order_by, **kwargs
        )

    def get_harvest_records_by_source(
        self, source_id, facets="", order_by="asc", **kwargs
    ):
        facet_string = f"harvest_source_id eq {source_id}"
        if facets:
            facet_string += "," + facets
        return self.pget_db_query(
            model="harvest_records", facets=facet_string, order_by=order_by, **kwargs
        )

    def refresh_dataset_mv(self):
        try:
            self.db.execute(text("""
                    DO $$
                    BEGIN
                        IF EXISTS (SELECT 1 FROM pg_class WHERE relname = 'dataset' AND relkind = 'm') THEN
                            REFRESH MATERIALIZED VIEW CONCURRENTLY dataset;
                        END IF;
                    END $$;
                """))
            self.db.commit()
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()

    def insert_view_counts_of_datasets(self, datasets):
        """
        truncates then populates dataset view count table

        used by scripts/update_dataset_view_count.py in monthly github action. data
        comes from google analytics.
        """

        try:
            self.db.execute(text("TRUNCATE TABLE dataset_view_count"))

            # postgres caps query parameters to signed 2**16
            # going with half (roughly 5000*3)
            size = 5000
            while datasets:
                self.db.execute(insert(DatasetViewCount).values(datasets[:size]))
                datasets = datasets[size:]

            self.db.commit()
        except Exception as e:
            logger.error("Error: %s", e)
            self.db.rollback()


class InvalidOrderByException(ValueError):
    """Raised when order_by references an invalid model field."""


class InvalidFacetException(ValueError):
    """Raised when a facet uses an operator or column the API doesn't allow."""


class UnsupportedFacetOperatorException(InvalidFacetException):
    pass


class UnsupportedFacetColumnException(InvalidFacetException):
    pass


def order_by_helper(model, order_by):
    """Build an ORDER BY clause for `model` from an `order_by` request value.

    Accepts a column name (`"name"`), a column name with a leading `-` for
    descending (`"-name"`), or the legacy literals `"asc"`/`"desc"` (and
    `None`/empty), which sort the model's default column. The default column is
    `date_created` when the model has one, else `name`. An unrecognized column
    name raises InvalidOrderByException.
    """
    default_column = "date_created" if hasattr(model, "date_created") else "name"
    if not order_by or order_by in ("asc", "desc"):
        column_name, descending = default_column, order_by == "desc"
    else:
        descending = order_by.startswith("-")
        column_name = order_by[1:] if descending else order_by
    if column_name not in model.__table__.columns.keys():
        raise InvalidOrderByException(f"Invalid order_by field: {column_name}")
    column = getattr(model, column_name)
    return column.desc() if descending else column.asc()


def resolve_order_by_string(model, order_by):
    """Resolve order_by parameter to the actual column and direction string.

    Returns the resolved order_by string (e.g., "-date_created", "name")
    that reflects what order_by_helper actually applies.
    """
    default_column = "date_created" if hasattr(model, "date_created") else "name"
    if not order_by or order_by in ("asc", "desc"):
        column_name, descending = default_column, order_by == "desc"
    else:
        descending = order_by.startswith("-")
        column_name = order_by[1:] if descending else order_by
    if column_name not in model.__table__.columns.keys():
        raise InvalidOrderByException(f"Invalid order_by field: {column_name}")
    return f"-{column_name}" if descending else column_name
