import logging
import os
import warnings

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, make_url

_server_url: URL | None = None
_worker_db: str | None = None
_worker_index: str | None = None


def _worker_suffix() -> str | None:
    worker = os.getenv("PYTEST_XDIST_WORKER")
    if not worker:
        return None
    # Concurrent runs reuse worker ids (gw0, gw1...), so the run id keeps
    # their databases apart. Trimmed to stay under Postgres' 63-char limit.
    return f"{os.environ['PYTEST_XDIST_TESTRUNUID'][:8]}_{worker}"


def use_worker_database() -> None:
    """Point this pytest-xdist worker at its own database.

    Must run before the app or harvester modules are imported: they build
    engines from DATABASE_URI at import time.
    """
    global _server_url, _worker_db

    suffix = _worker_suffix()
    if not suffix:
        return

    url = make_url(os.environ["DATABASE_URI"])
    worker_db = f"{url.database}_{suffix}"

    engine = create_engine(url, isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        conn.execute(text(f'CREATE DATABASE "{worker_db}"'))
    engine.dispose()
    _server_url, _worker_db = url, worker_db

    worker_url = url.set(database=worker_db)
    engine = create_engine(worker_url, isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        conn.execute(text("CREATE EXTENSION IF NOT EXISTS postgis"))
    engine.dispose()

    os.environ["DATABASE_URI"] = worker_url.render_as_string(hide_password=False)


def drop_worker_database() -> None:
    """Drop the database created by use_worker_database().

    Callers dispose their own engines first; FORCE ends any connection that
    is still open so the drop can't hang.
    """
    global _worker_db

    if _worker_db is None:
        return

    engine = create_engine(_server_url, isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        conn.execute(text(f'DROP DATABASE IF EXISTS "{_worker_db}" WITH (FORCE)'))
    engine.dispose()
    _worker_db = None


def use_worker_search_index() -> None:
    """Point this worker at its own OpenSearch index, so one worker's
    clean_opensearch_index can't wipe documents another is asserting on.

    Must run before search.client/writer/documents are imported: they copy
    INDEX_NAME at import time. Harvests run in subprocesses still use the
    default index, which no worker's tests read.
    """
    global _worker_index

    suffix = _worker_suffix()
    if not suffix:
        return

    import search.config

    _worker_index = f"{search.config.INDEX_NAME}_{suffix}".lower()
    search.config.INDEX_NAME = _worker_index


def drop_worker_search_index() -> None:
    global _worker_index

    if _worker_index is None or not os.getenv("OPENSEARCH_HOST"):
        return

    from opensearchpy.exceptions import ConnectionError as OpenSearchConnectionError

    from search.client import OpenSearchClient

    # Raw client: OpenSearchClient() would create the index just to delete it.
    client = OpenSearchClient._create_test_opensearch_client(
        OpenSearchClient._extract_hostname(os.environ["OPENSEARCH_HOST"])
    )
    # Unit runs have OPENSEARCH_HOST set but no OpenSearch, and the client
    # logs a traceback per failed retry.
    opensearch_logger = logging.getLogger("opensearch")
    level = opensearch_logger.level
    opensearch_logger.setLevel(logging.CRITICAL)
    try:
        client.indices.delete(index=_worker_index, ignore_unavailable=True)
    except OpenSearchConnectionError:
        pass
    except Exception as e:
        warnings.warn(f"Could not drop OpenSearch index {_worker_index}: {e!r}")
    finally:
        opensearch_logger.setLevel(level)
        client.close()
    _worker_index = None
