import logging
from datetime import datetime, timezone

from . import HarvesterDBInterface, db_interface

logger = logging.getLogger("harvest_runner")


# critical exceptions
class HarvestCriticalException(Exception):
    def __init__(self, msg, harvest_job_id):
        super().__init__(msg, harvest_job_id)

        self.msg = msg
        self.harvest_job_id = harvest_job_id

        self.db_interface: HarvesterDBInterface = db_interface
        self.logger = logging.getLogger("harvest_runner")

        error_data = {
            "harvest_job_id": self.harvest_job_id,
            "message": self.msg,
            "type": self.__class__.__name__,
            "date_created": datetime.now(timezone.utc),
        }

        job_status = {
            "status": "error",
            "date_finished": datetime.now(timezone.utc),
        }

        self.db_interface.add_harvest_job_error(error_data)
        self.db_interface.update_harvest_job(harvest_job_id, job_status)
        self.log_err()

    def log_err(self):
        self.logger.critical(self.msg, exc_info=True)


class ExtractExternalException(HarvestCriticalException):
    pass


class ExtractInternalException(HarvestCriticalException):
    pass


class CompareException(HarvestCriticalException):
    pass


class SendNotificationException(HarvestCriticalException):
    pass


class ClearJobException(HarvestCriticalException):
    pass


class ArchiveJobException(HarvestCriticalException):
    pass


def log_non_critical_error(
    msg, job_id, record_id, error_type, is_error=True, emit_log=True, severity="error"
):
    """Log a non-critical error into the database and logs.

    severity records whether the issue is an "error" or a "warning" on the
    stored harvest_record_error row. It is distinct from is_error, which marks
    the record as failed when True. When is_error is False, leave the current
    record status unchanged.

    If emit_log is False, then don't print the error into our logs.
    """
    error_data = {
        "message": msg,
        "type": error_type,
        "date_created": datetime.now(timezone.utc),
        "harvest_job_id": job_id,
        "harvest_record_id": record_id,
        "severity": severity,
    }

    db_interface.add_harvest_record_error(error_data)
    if is_error:
        db_interface.update_harvest_record(record_id, {"status": "error"})

    if emit_log:
        logger.error(msg, exc_info=True)


# non-critical exceptions
class HarvestNonCriticalException(Exception):
    def __init__(
        self, msg, harvest_job_id, harvest_record_id, is_error=True, severity="error"
    ):
        super().__init__(msg, harvest_job_id, harvest_record_id)
        self.msg = msg
        log_non_critical_error(
            msg,
            harvest_job_id,
            harvest_record_id,
            self.__class__.__name__,
            is_error,
            severity=severity,
        )


class ExternalRecordToClass(HarvestNonCriticalException):
    pass


class DuplicateIdentifierException(HarvestNonCriticalException):
    pass


class TransformationException(HarvestNonCriticalException):
    pass


class SpatialTransformationException(HarvestNonCriticalException):
    pass


class DCATUSToCKANException(HarvestNonCriticalException):
    pass


class SynchronizeException(HarvestNonCriticalException):
    pass


class CKANRejectionException(SynchronizeException):
    pass


class CKANDownException(SynchronizeException):
    pass


class NoIdentifierException(HarvestNonCriticalException):
    pass


class EmptyFieldNameException(Exception):
    def __init__(self, message="Field name cannot be an empty string"):
        self.message = message
        super().__init__(self.message)
