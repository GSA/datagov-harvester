import logging

import click
from flask import Blueprint

from database.interface import HarvesterDBInterface, HarvestSourceLockedError
from shared.constants import SCHEMA_TYPE_VALUES

from .evaluate_sources import evaluate_sources

source = Blueprint("harvest_source", __name__)

db = HarvesterDBInterface()
logger = logging.getLogger(__name__)


@source.cli.command("list")
def cli_list_harvest_source():
    """List all harvest sources"""
    harvest_sources = db.get_all_harvest_sources()
    if harvest_sources:
        for source in harvest_sources:
            print(f"{source.name} : {source.id}")
    else:
        print("No harvest sources found.")


@source.cli.command("delete")
@click.argument("id")
def cli_remove_harvest_source(id):
    """Queue an archive job for a harvest source by ID. The job permanently
    removes its harvest records when the load manager starts it."""
    user_email = "cli-user"
    _, message, status = db.queue_harvest_source_archive(id, user_email)
    print(message)
    if status != 202:
        raise SystemExit(1)


@source.cli.command("evaluate_sources")
def cli_evaluate_sources():
    """
    Evaluates existing sources to see if they are still availible,
    captures the response code, and schema type.
    """
    evaluate_sources()


@source.cli.command("force_reharvest_sources")
@click.option(
    "--schema-type-prefix",
    "schema_type_prefixes",
    multiple=True,
    help=(
        "Force-reharvest sources whose schema_type starts with this prefix. "
        "Repeatable, matched with startswith() against the source's "
        f"schema_type (one of: {', '.join(SCHEMA_TYPE_VALUES)}). "
        "E.g. 'dcatus' matches all DCAT-US schema types, 'iso19115' matches "
        "both ISO schema types. Omit to match sources of any schema type."
    ),
)
@click.option(
    "--organization",
    "organizations",
    multiple=True,
    help=(
        "Restrict to sources belonging to this organization, given by id or "
        "slug. Repeatable. Omit to match sources of any organization."
    ),
)
@click.option(
    "--source",
    "source_keys",
    multiple=True,
    help=(
        "Restrict to this harvest source, given by id or name. Repeatable. "
        "Omit to match sources of any name."
    ),
)
@click.option(
    "--dry-run/--no-dry-run",
    default=True,
    type=bool,
    help="List matching harvest sources without queuing any jobs.",
)
def cli_force_reharvest_sources(
    schema_type_prefixes, organizations, source_keys, dry_run
):
    """
    Force-reharvest every harvest source whose schema_type starts with one of
    the given --schema-type-prefix values, belongs to one of the given
    --organization values, and/or is one of the given --source values.
    Omitting all filters force-reharvests every harvest source. Dry run mode
    is enabled by default to prevent accidental mass triggering.

    Queues a "new" force_harvest job per source rather than starting each
    job's task immediately; the app's own scheduler picks up "new" jobs and
    starts them under its existing HARVEST_RUNNER_MAX_TASKS cap, the same way
    it drains regularly-scheduled harvests.

    Run against a deployed environment with, e.g.:
    `cf run-task datagov-harvest --command "flask harvest_source
    force_reharvest_sources --schema-type-prefix dcatus --no-dry-run"`
    """
    org_ids = None
    if organizations:
        org_ids = set()
        for identifier in organizations:
            org = db.get_organization(identifier) or db.get_organization_by_slug(
                identifier
            )
            if not org:
                print(f"No organization found matching '{identifier}'.")
                raise SystemExit(1)
            org_ids.add(org.id)

    all_sources = db.get_all_harvest_sources()
    if source_keys:
        known = {s.id for s in all_sources} | {s.name for s in all_sources}
        unknown = [key for key in source_keys if key not in known]
        if unknown:
            # Fail before queuing anything, so a typo in a long list can't
            # leave it half queued.
            print(f"No harvest source found matching: {', '.join(unknown)}")
            raise SystemExit(1)

    sources = [
        s
        for s in all_sources
        if (not schema_type_prefixes or s.schema_type.startswith(schema_type_prefixes))
        and (org_ids is None or s.organization_id in org_ids)
        and (not source_keys or s.id in source_keys or s.name in source_keys)
    ]

    filters_label = []
    if schema_type_prefixes:
        prefixes_label = ", ".join(schema_type_prefixes)
        filters_label.append(f"schema_type prefix in ({prefixes_label})")
    if organizations:
        filters_label.append(f"organization in ({', '.join(organizations)})")
    if source_keys:
        filters_label.append(f"{len(source_keys)} named source(s)")
    label = " and ".join(filters_label) if filters_label else "any source"
    print(f"Found {len(sources)} harvest source(s) matching {label}.")

    if dry_run:
        for s in sources:
            print(f"  {s.id}  {s.name}  ({s.schema_type})")
        print("Dry run: no jobs queued. Use --no-dry-run to queue them.")
        return

    failed = 0
    for s in sources:
        try:
            job, active_job = db.enqueue_harvest_job_if_idle(
                s.id, job_type="force_harvest"
            )
        except HarvestSourceLockedError:
            print(f"{s.id} ({s.name}): skipped, source is locked")
            continue
        except Exception:
            logger.exception("Failed to queue force harvest for source %s", s.id)
            print(f"{s.id} ({s.name}): failed to queue job")
            failed += 1
            continue
        if active_job:
            print(
                f"{s.id} ({s.name}): skipped, "
                f"job {active_job.id} already new/in_progress"
            )
            continue
        if job:
            print(f"{s.id} ({s.name}): queued job {job.id}")
        else:
            print(f"{s.id} ({s.name}): failed to queue job")

    if failed:
        raise SystemExit(1)
