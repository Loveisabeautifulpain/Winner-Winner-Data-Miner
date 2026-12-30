"""Consistent reads of the serving views."""

import hashlib
import os
from contextlib import contextmanager, nullcontext

import psycopg
from psycopg import sql
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row, tuple_row

from services.serving.contract import ServingError

_MATCH = ("shard", "match_id")
_COHORT = ("source_type", "tournament_id", "shard", "map", "mode", "match_date")
_SESSION = ("simulation_id", "shard", "match_id")
_CONTRIBUTION = _MATCH + ("metric", "phase", "dimension", "subdimension")
# View -> columns that its rows are ordered by.
VIEWS = {
    "current_snapshot": ("generation",),
    "historical": _CONTRIBUTION,
    "recent": _CONTRIBUTION,
    "unified": _CONTRIBUTION,
    "unified_totals": _COHORT[:-1],
    "pending": _MATCH,
    "overview": _COHORT,
    "overview_participants": _MATCH + ("player_key",),
    "overview_quality": _MATCH + ("feature", "event_type"),
    "overview_failures": _MATCH,
    "overview_runs": ("run_id",) + _COHORT,
    "history_combat": _COHORT + ("phase",),
    "history_weapons": _COHORT + ("phase", "weapon_id"),
    "history_distribution": _COHORT + ("metric", "phase", "dimension"),
    "tournament": ("tournament_id",) + _MATCH + ("team_id",),
    "session_view": _SESSION,
    "session_teams": _SESSION + ("place", "team_id"),
    "session_feed": _SESSION + ("position",),
    "session_windows": _SESSION + ("window_index", "phase"),
}


def connect(dsn=None):
    """Autocommit connection to dsn, by default the one in WWDM_PG_DSN."""
    dsn = dsn or os.environ.get("WWDM_PG_DSN")
    if not dsn:
        raise ServingError("WWDM_PG_DSN is not set")
    return psycopg.connect(dsn, autocommit=True)


@contextmanager
def reading(conn):
    """All reads inside see the same generation, whatever is published meanwhile."""
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise ServingError("the connection has an open transaction")
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        yield conn


def fetch(conn, view, **filters):
    """Rows of a view as dicts, where every column in filters has the value."""
    if view not in VIEWS:
        raise ValueError("unknown view " + str(view))
    query = sql.SQL("SELECT * FROM {}").format(sql.Identifier("serving", view))
    if filters:
        query += sql.SQL(" WHERE ") + sql.SQL(" AND ").join(
            sql.SQL("{} IS NOT DISTINCT FROM %s").format(sql.Identifier(name))
            for name in filters)
    query += sql.SQL(" ORDER BY ") + sql.SQL(", ").join(
        map(sql.Identifier, VIEWS[view]))
    idle = conn.info.transaction_status == TransactionStatus.IDLE
    with conn.transaction() if idle else nullcontext(), \
            conn.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(query, tuple(filters.values())).fetchall()


def current(conn):
    """The active snapshot. snapshot_id is None before the first publication."""
    return fetch(conn, "current_snapshot")[0]


def canonical_state(conn):
    """Logical checksum and totals of everything that path B must not change."""
    digest = hashlib.sha256()
    with reading(conn), conn.cursor(row_factory=tuple_row) as cursor:
        for view in ("current_snapshot", "historical", "unified", "pending"):
            digest.update(view.encode() + b"\n")
            for line, in cursor.execute(
                    sql.SQL('SELECT row_to_json(x)::text COLLATE "C" FROM {} x '
                            "ORDER BY 1").format(sql.Identifier("serving", view))):
                digest.update(line.encode() + b"\n")
        matches, hits, kills, damage = cursor.execute(
            "SELECT coalesce(sum(match_count), 0)::bigint, sum(hits)::bigint, "
            "sum(kills)::bigint, sum(damage) FROM serving.unified_totals").fetchone()
    return {"checksum": digest.hexdigest(), "match_count": matches, "hits": hits,
            "kills": kills, "damage": damage}
