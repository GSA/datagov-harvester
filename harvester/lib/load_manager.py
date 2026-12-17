import logging
import os
from datetime import datetime
from functools import wraps

from sqlalchemy.orm import scoped_session, sessionmaker

from database.interface import HarvesterDBInterface, HarvestSourceLockedError
from harvester import SMTP_CONFIG, engine
from harvester.lib.task_handler import create_task_handler
from harvester.utils.env_utils import with_environment_prefix
from harvester.utils.general_utils import (
    create_future_date,
    get_datetime,
    send_email_to_recipients,
)
from harvester.utils.harvest_job_email import (
    reharvest_link_guidance,
    render_harvest_job_email_html,
)
from harvester.utils.notification_frequency import notification_frequency_notice
from harvester.utils.reharvest_links import create_reharvest_url

session = scoped_session(sessionmaker(bind=engine, autoflush=True))
interface = HarvesterDBInterface(session=session)

MAX_TASKS_COUNT = int(os.getenv("HARVEST_RUNNER_MAX_TASKS", 5))


logger = logging.getLogger("harvest_admin")


def closes_session(method):
    @wraps(method)
    def wrapper(*args, **kwargs):
        try:
            return method(*args, **kwargs)
        finally:
            interface.close()

    return wrapper


class LoadManager:
    def __init__(self):
        self.handler = create_task_handler()

    def _email_recipients_of_failed_jobs(self, failed_jobs: list[tuple]):
        """
        Emails recipients of recently failed jobs
        """
        for job_id, source_name, source_id in failed_jobs:
            job_url = f"{SMTP_CONFIG['base_url']}/harvest_job/{job_id}"
            recipient = SMTP_CONFIG.get("recipient")
            if not recipient:
                continue
            source = interface.get_harvest_source(source_id)
            notification_frequency = source.notification_frequency if source else None
            interface.close()
            frequency_notice = notification_frequency_notice(notification_frequency)
            refresh_url = create_reharvest_url(
                SMTP_CONFIG["base_url"],
                os.getenv("FLASK_APP_SECRET_KEY"),
                recipient,
                source_id,
                job_id,
            )
            subject = with_environment_prefix(
                f"Failed job cleaned up for {source_name}"
            )
            html_body = render_harvest_job_email_html(
                title=subject,
                introduction=(
                    "An in-progress harvest job stopped unexpectedly and was "
                    "marked as failed."
                ),
                source_name=source_name,
                job_id=job_id,
                job_url=job_url,
                refresh_url=refresh_url,
                footer_message="This is an automated Data.gov Harvester notice.",
                notification_frequency=notification_frequency,
            )
            body = (
                f"The harvest job ({job_id}) for harvest source {source_name}\n"
                "was found to have failed.\n\n"
                f"You can view the details here: {job_url}\n\n"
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
                body += f"\n\n{frequency_notice.text}"
            send_email_to_recipients(
                [recipient],
                subject,
                body,
                html_body=html_body,
            )
            logger.info(
                "Reharvest link emailed recipient=%s source_id=%s report_job_id=%s",
                recipient,
                source_id,
                job_id,
            )

    def _handle_failed_job(self, job):
        """Handle a HarvestJob that failed.

        A failed job has status in_progress in the database but there isn't a
        task running for it. Something happened to its task but we likely
        don't know what. Minimally, set the state to `error` and record a job
        error that we saw this.

        The next run is already stored on the harvest source as date_next_run
        (bumped when the job was enqueued), so we are choosing not to retry
        these.
        """
        interface.update_harvest_job(
            job.id,
            {
                "status": "error",
                "date_finished": get_datetime(),
            },
        )
        interface.add_harvest_job_error(
            {
                "date_created": get_datetime(),
                "type": "FailedJobCleanup",
                "message": "In-progress job stopped running for an unknown reason.",
                "harvest_job_id": job.id,
            }
        )

        return job.id, job.source.name, job.harvest_source_id

    def _clean_old_jobs(self):
        """Check for in_progress jobs in the database that aren't running."""
        running_tasks = self.handler.get_running_app_tasks()
        running_harvest_ids = set(self.handler.job_ids_from_tasks(running_tasks))

        in_progress_jobs = interface.get_in_progress_jobs()
        failed_jobs = [
            job for job in in_progress_jobs if job.id not in running_harvest_ids
        ]

        job_email_data = []
        for job in failed_jobs:
            failed_job = self._handle_failed_job(job)
            job_email_data.append(failed_job)

        # db work is complete for this function
        interface.close()

        self._email_recipients_of_failed_jobs(job_email_data)

    def _drop_queued_jobs(self, source_id):
        """Delete waiting status=new jobs for a source (e.g. frequency change)."""
        queued_jobs = interface.get_queued_harvest_jobs_for_source(source_id)
        for job in queued_jobs:
            interface.delete_harvest_job(job.id)
            logger.info(f"Deleted harvest job: {job.id} for source {source_id}.")
        return queued_jobs

    def _enqueue_due_sources(self):
        """Create a job for each due source and bump date_next_run."""
        for source in interface.get_due_harvest_sources():
            try:
                next_run = create_future_date(source.frequency)
                job_data, active_job = interface.enqueue_harvest_job_if_idle(
                    source.id, next_run=next_run, require_due=True
                )
            except HarvestSourceLockedError:
                logger.info("Skipped source %s: source is locked.", source.id)
                continue
            except Exception:
                logger.exception(
                    "Failed to queue harvest job for source %s.", source.id
                )
                continue
            if not job_data:
                if active_job:
                    logger.info(
                        "Skipped source %s: job %s already active.",
                        source.id,
                        active_job.id,
                    )
                else:
                    logger.info(
                        "Skipped source %s: no longer due.",
                        source.id,
                    )
                continue
            logger.info(
                f"Queued harvest job {job_data.id} for source {source.id}; "
                f"next run at {next_run}."
            )

    @closes_session
    def _start_new_jobs(self, check_from_task=False):
        """Start new jobs to be done, up to the max tasks count.

        If check_from_task is True, then this is being called from a running
        task before it stops so we adjust the running_tasks calculation and
        only schedule at most one new job.
        """
        running_tasks = self.handler.num_running_app_tasks()
        if running_tasks is None:
            # None here indicates that tasks couldn't be listed with the API
            # so be safe by not doing anything.
            logger.warning("Not starting new jobs because tasks could not be listed")
            return

        self._enqueue_due_sources()

        if check_from_task:
            running_tasks -= 1

        if running_tasks >= MAX_TASKS_COUNT:
            logger.info(
                f"{running_tasks} running tasks >= max tasks count ({MAX_TASKS_COUNT})."  # noqa E501
            )
            return
        else:
            slots = MAX_TASKS_COUNT - running_tasks

        if check_from_task:
            # from a task only do 1 at most
            slots = 1 if slots > 0 else 0

        # invoke cf_task with next jobs
        # then mark the job as running in the DB
        jobs = [
            job.to_dict() for job in interface.get_new_harvest_jobs_in_past(limit=slots)
        ]
        for job in jobs:
            self.start_job(job["id"], job["job_type"])

    @closes_session
    def start(self):
        """Queue and start due harvest jobs from a dedicated runner task."""
        self._clean_old_jobs()
        self._start_new_jobs()

    @closes_session
    def start_job(self, job_id, job_type="harvest"):
        """
        prepares the jobs in the database then starts the job as a cloud foundry
        task

        the reason behind this is to isolate db interactions from irrelevant network
        calls (i.e. call to cf api to start task) to avoid "idle-in-transactions"

        Returns a ``(message, category)`` tuple; ``category`` is the flash
        category ("success", "warning" or "error") for showing ``message``.
        """
        try:
            msg = self._prepare_job_in_db(job_id)
            if msg:
                return msg

            interface.close()  # db work is done. close the session.

            self._start_job_as_task(job_id, job_type)

            return f"Updated job {job_id} to in_progress", "success"

        except Exception:
            logger.exception("LoadManager: start_job failed for job %s", job_id)

            reverted = False
            try:
                interface.update_harvest_job(
                    job_id, {"status": "new", "date_started": None}
                )
                reverted = True
                logger.info("Reverted job %s back to 'new' after failure.", job_id)
            except Exception:
                logger.exception("Failed to reset job %s status", job_id)

            if reverted:
                return (
                    f"Can't trigger harvest. Job {job_id} failed to start "
                    f"and was reset to 'new'. Please try again.",
                    "error",
                )
            return (
                f"Can't trigger harvest. Job {job_id} failed to start and may be "
                f"stuck in progress. Please contact an administrator.",
                "error",
            )

    def _prepare_job_in_db(self, job_id: str):
        """
        updates the job in the database in preparation of starting the work as a cloud
        foundry task

        Returns None when the job is ready to start, otherwise a
        ``(message, category)`` tuple explaining why it was not started.
        """
        harvest_job = interface.get_harvest_job(job_id)

        # Try to atomically transition this job from 'new' -> 'in_progress'.
        try:
            updated = interface.start_harvest_job_if_unlocked(job_id, get_datetime())
        except HarvestSourceLockedError:
            return (
                "Can't trigger harvest. Harvest source "
                f"{harvest_job.harvest_source_id} is locked.",
                "error",
            )
        if not updated:
            return (
                f"Can't trigger harvest. Job {job_id} already started "
                f"or not in 'new' state.",
                "warning",
            )

        logger.info("Updated job %s to in_progress", updated.id)

        # Excludes this job via facets, so any result here means
        # another job is already in progress; we only need 1 to confirm that.
        jobs_in_progress = interface.pget_harvest_jobs(
            facets=f"harvest_source_id eq {harvest_job.harvest_source_id},status eq in_progress,id ne {job_id}",  # noqa E501
            per_page=1,
            page=0,
        )
        if len(jobs_in_progress):
            interface.update_harvest_job(
                job_id, {"status": "new", "date_started": None}
            )
            logger.info(
                "Job %s already in progress. Reverted job %s back to 'new'.",
                jobs_in_progress[0].id,
                job_id,
            )
            return (
                f"Can't trigger harvest. Job {jobs_in_progress[0].id} "
                f"already in progress.",
                "warning",
            )

    def _start_job_as_task(self, job_id: str, job_type: str):
        """task manager start interface, takes a job_id"""
        task_contract = {
            "command": f"python harvester/harvest.py {job_id} {job_type}",
            "task_id": f"harvest-job-{job_id}-{job_type}",
        }

        # No revert here; the outer handler owns cleanup for any failure below.
        self.handler.start_task(**task_contract)

    @closes_session
    def stop_job(self, job_id, job_type="harvest"):
        """task manager stop interface, takes a job_id

        Returns a ``(message, category)`` tuple; ``category`` is the flash
        category ("success", "warning" or "error") for showing ``message``.
        """
        tasks = self.handler.get_all_app_tasks()
        if tasks is None:
            # couldn't list tasks, nothing to do
            return f"Could not stop job {job_id}, can't list tasks", "error"
        job_task = [
            (t["guid"], t["state"])
            for t in tasks
            if t["name"] == f"harvest-job-{job_id}-{job_type}"
        ]

        if len(job_task) == 0:
            return f"No task with job_id: {job_id}", "warning"

        # Task options from https://v3-apidocs.cloudfoundry.org/version/3.202.0/index.html#tasks
        # Should be nothing to do, but make sure the job is marked error if needed
        if job_task[0][1] in ["SUCCEEDED", "CANCELING", "FAILED"]:
            current_job = interface.get_harvest_job(job_id)
            if current_job.status not in ["complete", "error"]:
                updated_job = interface.update_harvest_job(
                    job_id, {"status": "error", "date_finished": get_datetime()}
                )
                message = f"Task for job {updated_job.id} is not running, but marked job as error."  # noqa E501
            else:
                message = f"Task for job {job_id} is not running, job status is {current_job.status}."  # noqa E501

            logger.info(message)
            return message, "warning"

        self.handler.stop_task(job_task[0][0])

        updated_job = interface.update_harvest_job(
            job_id, {"status": "error", "date_finished": get_datetime()}
        )
        interface.add_harvest_job_error(
            {
                "date_created": get_datetime(),
                "type": "CancelledJob",
                "message": "Job was manually cancelled.",
                "harvest_job_id": updated_job.id,
            }
        )
        message = f"Updated job {updated_job.id} to error and stopped the job."
        logger.info(message)
        return message, "success"

    @closes_session
    def reschedule_next_run(self, source_id):
        """Set date_next_run on harvest source registration or frequency change.

        Drops any waiting new job for the source. Does not create a job row.
        """
        self._drop_queued_jobs(source_id)
        source = interface.get_harvest_source(source_id)
        if source.frequency == "manual":
            interface.update_harvest_source(source_id, {"date_next_run": None})
            logger.info("No next run scheduled for manual source.")
            return "No next run scheduled for manual source."

        next_run = create_future_date(source.frequency)
        interface.update_harvest_source(source_id, {"date_next_run": next_run})
        message = f"Set next harvest run for {source_id} at {next_run}."
        logger.info(message)
        return message

    @closes_session
    def schedule_next_job(self, source_id):
        """Stamp date_next_run if the source does not already have a future run."""
        source = interface.get_harvest_source(source_id)
        if source.frequency == "manual":
            logger.info("No next run scheduled for manual source.")
            return "No next run scheduled for manual source."

        if source.date_next_run and source.date_next_run > datetime.now():
            message = (
                f"Next harvest already scheduled for source {source_id} at "
                f"{source.date_next_run}."
            )
            logger.info(message)
            return message

        next_run = create_future_date(source.frequency)
        interface.update_harvest_source(source_id, {"date_next_run": next_run})
        message = f"Set next harvest run for {source_id} at {next_run}."
        logger.info(message)
        return message

    @closes_session
    def trigger_archive_job(self, source_id, user_email):
        """Queue an archive job for a source and start it as a task.

        Returns a ``(message, status)`` tuple; ``status`` is 202 once the job
        is started, otherwise the HTTP status explaining why it wasn't.
        """
        job, message, status = interface.queue_harvest_source_archive(
            source_id, user_email
        )
        if job is None:
            return message, status

        job_id = job.id
        message, category = self.start_job(job_id, "archive")
        if category != "success":
            return message, 500
        return (
            f"Archive job {job_id} started. The harvest source will be "
            "archived when the job finishes.",
            202,
        )

    @closes_session
    def trigger_manual_job(self, source_id, job_type="harvest"):
        """manual trigger harvest job, takes a source_id

        Returns a ``(message, category)`` tuple; ``category`` is the flash
        category ("success", "warning" or "error") for showing ``message``.
        """
        try:
            job_data, active_job = interface.enqueue_harvest_job_if_idle(
                source_id, job_type=job_type
            )
            if active_job:
                if active_job.status == "in_progress":
                    return (
                        f"Can't trigger harvest. Job {active_job.id} already in progress.",  # noqa E501
                        "warning",
                    )
                return (
                    f"Can't trigger harvest. Job {active_job.id} already queued.",
                    "warning",
                )
            if job_data:
                logger.info(
                    f"Created new manual harvest job: for {job_data.harvest_source_id}."
                )
                return self.start_job(job_data.id, job_type)
            return (
                f"Can't trigger harvest. No job was created for {source_id}.",
                "error",
            )
        except HarvestSourceLockedError:
            return (
                f"Can't trigger harvest. Harvest source {source_id} is locked.",
                "error",
            )
        except Exception as e:
            message = f"LoadManager: trigger_manual_job failed :: {repr(e)}"
            logger.error(message)
            return message, "error"
