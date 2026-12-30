"""Connection of the dashboard to the serving views. It can only read."""

import os

import psycopg
from psycopg import conninfo

from services.serving import ServingError, connect

READER_ROLE = "wwdm_reader"
CONNECT_TIMEOUT_S = 5
FAILURES = (psycopg.Error, ServingError)


def open_reader():
    """New connection to WWDM_PG_DSN with the privileges of wwdm_reader only."""
    dsn = os.environ.get("WWDM_PG_DSN")
    if not dsn:
        raise ServingError("WWDM_PG_DSN is not set")
    conn = connect(conninfo.make_conninfo(dsn, connect_timeout=CONNECT_TIMEOUT_S))
    try:
        conn.execute("SET ROLE " + READER_ROLE)
    except BaseException:
        conn.close()
        raise
    return conn


def failure_code(error):
    """Code for the page. The text of the error can hold parts of the DSN."""
    if isinstance(error, (psycopg.OperationalError, psycopg.InterfaceError)):
        return "disconnected"
    return "not_configured" if isinstance(error, ServingError) else "query_failed"
