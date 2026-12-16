import csv
import json

from apiflask.schemas import FileSchema
from flask import (
    Response,
    flash,
    jsonify,
    make_response,
    redirect,
    request,
    stream_with_context,
    url_for,
)
from markupsafe import escape
from marshmallow import ValidationError

from app import deps
from app.api_schemas import JobCreate, JobInfo
from app.deps import (
    JSON_NOT_FOUND,
    _job_action_result,
    _log_mutation,
    logger,
    login_required,
    valid_id_required,
)
from database.interface import HarvestSourceLockedError
from harvester.utils.general_utils import is_valid_uuid4

from . import api


@api.post("/harvest_job/add")
@api.doc(hide=True)
@login_required
def add_harvest_job():
    if not request.is_json:
        return make_response(jsonify({"error": "Request must be JSON"}), 415)
    job_data = request.json
    if not isinstance(job_data, dict):
        return {"error": "Failed to add harvest job."}, 400
    if job_data.get("status") in ("new", "in_progress"):
        try:
            job_data = JobCreate().load(job_data)
        except ValidationError:
            return {"error": "Failed to add harvest job."}, 400
        try:
            job, active_job = deps.db.enqueue_harvest_job_if_idle(
                job_data["harvest_source_id"], job_data=job_data
            )
        except HarvestSourceLockedError:
            return {"error": "Harvest source is locked."}, 409
        except (KeyError, ValueError):
            return {"error": "Failed to add harvest job."}, 400
        except Exception:
            logger.exception("Failed to add harvest job")
            return {"error": "Failed to add harvest job."}, 500
        if active_job:
            return {"error": f"Job {active_job.id} already active."}, 409
    else:
        job = deps.db.add_harvest_job(job_data)
    if job:
        _log_mutation(
            "create",
            "harvest_job",
            job.id,
            harvest_source_id=job.harvest_source_id,
            status=job.status,
        )
        return {"message": f"Added new harvest job with ID: {job.id}"}, 200
    else:
        return {"error": "Failed to add harvest job."}, 400


@api.get("/harvest_job/<job_id>")
@api.doc(
    responses={
        200: {
            "description": "View harvest job",
            "content": {"application/json": {"schema": JobInfo}},
        }
    }
)
@valid_id_required
def get_harvest_job(job_id):
    """Return the JSON representation of a harvest job."""
    job = deps.db.get_harvest_job(job_id)
    return jsonify(deps.db._to_dict(job)) if job else JSON_NOT_FOUND()


@api.route("/harvest_job/<job_id>", methods=["PUT"])
@api.doc(hide=True)
@login_required
@valid_id_required
def update_harvest_job(job_id):
    result = deps.db.update_harvest_job(job_id, request.json)
    _log_mutation(
        "edit",
        "harvest_job",
        job_id,
        harvest_source_id=getattr(result, "harvest_source_id", None),
        status=getattr(result, "status", None),
    )
    return jsonify(deps.db._to_dict(result))


@api.route("/harvest_job/<job_id>", methods=["DELETE"])
@api.doc(hide=True)
@login_required
@valid_id_required
def delete_harvest_job(job_id):
    result = deps.db.delete_harvest_job(job_id)
    _log_mutation("delete", "harvest_job", job_id)
    return escape(result)


@api.route("/harvest_job/cancel/<job_id>", methods=["GET", "POST"])
@api.doc(hide=True)
@login_required
@valid_id_required
def cancel_harvest_job(job_id):
    """Cancels a harvest job"""
    if not is_valid_uuid4(job_id):
        flash("Invalid job ID.", "error")
        return redirect("/")
    try:
        message, category = deps.load_manager.stop_job(job_id)
    except Exception:
        _log_mutation("cancel", "harvest_job", job_id, result="error")
        raise
    _log_mutation("cancel", "harvest_job", job_id, result=_job_action_result(category))
    flash(message, category)
    return redirect(url_for("main.view_harvest_job", job_id=job_id))


@api.route("/harvest_job/<string:job_id>/errors/<string:error_type>", methods=["GET"])
@api.doc(
    responses={
        200: {
            "description": "Error report as CSV file",
            "content": {"text/csv": {"schema": {"type": "string"}}},
        },
        400: {"description": "Invalid error type"},
        404: {"description": "Job not found"},
    }
)
@api.output(FileSchema, content_type="text/csv")
def download_harvest_errors_by_job(job_id, error_type):
    if not is_valid_uuid4(job_id):
        return JSON_NOT_FOUND()
    try:
        if error_type not in ["job", "record"]:
            return "Invalid error type. Must be 'job' or 'record'", 400

        class Echo:
            def write(self, value):
                return value

        csv_writer = csv.writer(Echo())

        def generate_csv():
            if error_type == "job":
                header = [
                    "harvest_job_id",
                    "date_created",
                    "job_error_type",
                    "message",
                    "harvest_job_error_id",
                ]
                yield csv_writer.writerow(header)

                errors = deps.db._to_dict(deps.db.get_harvest_job_errors_by_job(job_id))
                for error_dict in errors:
                    row = [
                        str(error_dict.get("harvest_job_id", "")),
                        str(error_dict.get("date_created", "")),
                        str(error_dict.get("type", "")),
                        str(error_dict.get("message", "")),
                        str(error_dict.get("id", "")),
                    ]
                    yield csv_writer.writerow(row)

            elif error_type == "record":
                header = [
                    "record_error_id",
                    "identifier",
                    "title",
                    "harvest_record_id",
                    "record_error_type",
                    "severity",
                    "message",
                    "date_created",
                ]
                yield csv_writer.writerow(header)

                for error in deps.db.stream_harvest_record_errors_by_job(job_id):
                    title = ""
                    source_raw = error["source_raw"]
                    if source_raw:
                        try:
                            title = json.loads(source_raw).get("title", "")
                        except (json.JSONDecodeError, AttributeError):
                            title = ""

                    row = [
                        str(error["id"]) if error["id"] else "",
                        str(error["identifier"]) if error["identifier"] else "",
                        str(title),
                        (
                            str(error["harvest_record_id"])
                            if error["harvest_record_id"]
                            else ""
                        ),
                        str(error["type"]) if error["type"] else "",
                        str(error["severity"]) if error["severity"] else "",
                        str(error["message"]) if error["message"] else "",
                        str(error["date_created"]) if error["date_created"] else "",
                    ]
                    yield csv_writer.writerow(row)

        return Response(
            stream_with_context(generate_csv()),
            mimetype="text/csv",
            headers={
                "Content-Disposition": (
                    f"attachment; filename={job_id}_{error_type}_errors.csv"
                ),
                "Content-Type": "text/csv",
            },
        )

    except Exception as e:
        logger.error(f"Error in download_harvest_errors_by_job: {repr(e)}")
        return "Error generating error report", 500
