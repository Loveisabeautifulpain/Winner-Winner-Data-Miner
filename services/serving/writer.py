"""Transactions that write PostgreSQL. Each one commits completely or not at all."""

from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

from psycopg import sql
from psycopg.pq import TransactionStatus
from psycopg.rows import tuple_row

from pipelines.stream.contract import COMPLETE
from services.serving.contract import (
    BASELINE_MIN_MATCHES,
    LAYOUT,
    Conflict,
    InvalidInput,
    ServingError,
    StaleWriter,
    check_run,
    check_session,
    check_snapshot,
    exact_sum,
    fingerprint,
    instant_key,
    match_date,
    progress,
    recent_rows,
)

CANONICAL_ROLE = "wwdm_canonical"
SIMULATION_ROLE = "wwdm_simulation"
SCHEMA_FILE = Path(__file__).resolve().parents[2] / "db" / "serving.sql"

_M = ("load_id", "shard", "match_id")
_COLUMNS = {
    "serving.coverage": _M + (
        "revision", "source_type", "tournament_id", "map", "mode", "roster_valid",
        "match_date", "start_at", "end_at", "end_key", "duration_s",
        "source_bytes"),
    "serving.contributions": _M + (
        "phase", "metric", "dimension", "subdimension", "n", "value", "status",
        "reason"),
    "serving.participants": _M + (
        "participant_id", "player_key", "team_id", "kind", "survival_s"),
    "serving.teams": _M + ("team_id", "rank"),
    "serving.quality": _M + (
        "feature", "event_type", "eligible", "reason", "input_count",
        "accepted_count", "rejected_count"),
    "serving.failed_matches": _M + ("stage", "reason"),
    "serving.phases": _M + ("phase", "begin_s", "end_s"),
    "serving.combat_facts": _M + (
        "event_index", "kind", "elapsed_s", "phase", "team", "damage"),
    "serving.recent_contributions": (
        "shard", "match_id", "revision", "phase", "metric", "dimension", "n",
        "value"),
    "serving.event_ledger": (
        "shard", "match_id", "revision", "event_index", "event_type", "event_time",
        "digest"),
    "simulation.contributions": (
        "simulation_id", "shard", "match_id", "window_index", "phase", "metric",
        "dimension", "n", "value"),
    "simulation.event_ledger": (
        "simulation_id", "shard", "match_id", "event_index", "position",
        "event_type", "event_time", "digest", "elapsed_s", "phase", "kind", "team",
        "victim_team", "damage"),
    "collection.run_results": (
        "load_id", "run_id", "shard", "match_id", "outcome"),
}


@dataclass(frozen=True)
class PublishResult:
    generation: int
    reused: bool  # the same content was already active


def install(conn):
    """Create the schemas, roles and views. Needs the owner of the database."""
    _require_idle(conn)
    with conn.transaction(), conn.cursor(row_factory=tuple_row) as cursor:
        cursor.execute(SCHEMA_FILE.read_text("utf-8"))
        found = cursor.execute("SELECT version FROM serving.layout").fetchall()
        if found != [(LAYOUT,)]:
            raise ServingError("the database has another layout")


def publish_snapshot(conn, snapshot, *, expected_generation, after_write=None):
    """Load a GoldSnapshot and make it active, in one transaction.

    expected_generation is the generation that was active when the writer started.
    after_write(step) is called inside the transaction, at "loaded" and "switched";
    tests raise there.
    """
    check_snapshot(snapshot)
    digest = fingerprint(replace(snapshot, batch_id=None))
    with _transaction(conn, CANONICAL_ROLE) as cursor:
        active, generation = cursor.execute(
            "SELECT load_id, generation FROM serving.active_snapshot FOR UPDATE"
        ).fetchone()
        found = cursor.execute(
            "SELECT load_id, content_sha256 FROM serving.snapshots "
            "WHERE snapshot_id = %s AND metric_version = %s",
            (snapshot.snapshot_id, snapshot.metric_version)).fetchone()
        if found is not None and found[1] != digest:
            raise Conflict("the snapshot was already loaded with other content")
        if found is not None and found[0] == active:
            return PublishResult(generation, True)  # a retry after the commit
        if generation != expected_generation:
            raise StaleWriter(f"generation is {generation}, "
                              f"not {expected_generation}")
        load_id = found[0] if found else _load(cursor, snapshot, digest)
        _call(after_write, "loaded")
        if found is None:
            _verify(cursor, load_id, snapshot)
        _keep_failed(cursor, load_id, active, loaded_now=found is None)
        cursor.execute(
            "UPDATE serving.active_snapshot SET load_id = %s, "
            "generation = generation + 1, published_at = now()", (load_id,))
        _call(after_write, "switched")
    return PublishResult(generation + 1, False)


def _load(cursor, snapshot, digest):
    load_id = cursor.execute(
        "INSERT INTO serving.snapshots (snapshot_id, metric_version, definition, "
        "batch_id, content_sha256, match_count) VALUES (%s,%s,%s,%s,%s,%s) "
        "RETURNING load_id",
        (snapshot.snapshot_id, snapshot.metric_version, snapshot.definition,
         snapshot.batch_id, digest, len(snapshot.matches))).fetchone()[0]
    _copy(cursor, "serving.coverage", (
        (load_id, m.shard, m.match_id, m.revision, m.source_type, m.tournament_id,
         m.map, m.mode, m.roster_valid, match_date(m.start_at, m.created_at),
         m.start_at, m.end_at, instant_key(m.end_at), m.duration_s, m.source_bytes)
        for m in snapshot.matches))
    for table, rows in _match_rows(snapshot).items():
        columns = _COLUMNS[table][len(_M):]
        _copy(cursor, table, (
            (load_id, match.shard, match.match_id,
             *[getattr(row, name) for name in columns])
            for match, row in rows))
    _copy(cursor, "serving.failed_matches", (
        (load_id, f.shard, f.match_id, f.stage, f.reason) for f in snapshot.failed))
    return load_id


def _match_rows(snapshot):
    """{table: [(match, row)]} of the tables with rows of a match."""
    found = {}
    for name in ("contributions", "participants", "teams", "quality"):
        found["serving." + name] = [
            (match, row) for match in snapshot.matches for row in getattr(match, name)]
    for table, name in (("phases", "phases"), ("combat_facts", "facts")):
        found["serving." + table] = [
            (match, row) for match in snapshot.matches if match.timeline is not None
            for row in getattr(match.timeline, name)]
    return found


def _verify(cursor, load_id, snapshot):
    """Compare what was stored with the input before the pointer moves."""
    tables = _match_rows(snapshot)
    want = {table: len(rows) for table, rows in tables.items()}
    want["serving.coverage"] = len(snapshot.matches)
    want["serving.failed_matches"] = len(snapshot.failed)
    for table, count in want.items():
        found = cursor.execute(
            sql.SQL("SELECT count(*) FROM {} WHERE load_id = %s").format(
                _identifier(table)), (load_id,)).fetchone()[0]
        if found != count:
            raise ServingError(f"{table} has {found} rows, not {count}")
    rows = [row for _, row in tables["serving.contributions"]]
    totals = cursor.execute(
        "SELECT coalesce(sum(n), 0), coalesce(sum(value), 0) "
        "FROM serving.contributions WHERE load_id = %s", (load_id,)).fetchone()
    if totals != (sum(row.n or 0 for row in rows),
                  exact_sum(row.value for row in rows if row.value is not None)):
        raise ServingError("stored contributions differ from the snapshot")


def _keep_failed(cursor, load_id, active, loaded_now):
    """Copy covered matches that failed in the new load from the active one.

    They stay in failed_matches too, which makes them pending. Refuses to publish
    where a copy would mix rules or change a load that was already committed.
    """
    lost = cursor.execute("""
        SELECT f.shard, f.match_id
        FROM serving.failed_matches f
        JOIN serving.coverage c ON c.load_id = %s AND c.shard = f.shard
            AND c.match_id = f.match_id
        WHERE f.load_id = %s AND NOT EXISTS (
            SELECT 1 FROM serving.coverage n
            WHERE n.load_id = f.load_id AND n.shard = f.shard
                AND n.match_id = f.match_id)""", (active, load_id)).fetchall()
    if not lost:
        return
    rules = cursor.execute(
        "SELECT DISTINCT metric_version, definition FROM serving.snapshots "
        "WHERE load_id IN (%s, %s)", (active, load_id)).fetchall()
    if not loaded_now or len(rules) != 1:
        raise InvalidInput(f"{len(lost)} covered matches failed and cannot be kept")
    shards, matches = map(list, zip(*lost))
    for table, columns in _COLUMNS.items():
        if columns[:len(_M)] != _M or table == "serving.failed_matches":
            continue
        names = _names(columns[1:])
        cursor.execute(
            sql.SQL("INSERT INTO {table} (load_id, {names}) "
                    "SELECT %s, {names} FROM {table} WHERE load_id = %s "
                    "AND (shard, match_id) IN "
                    "(SELECT * FROM unnest(%s::text[], %s::text[]))").format(
                table=_identifier(table), names=names),
            (load_id, active, shards, matches))
    cursor.execute("UPDATE serving.snapshots SET match_count = match_count + %s "
                   "WHERE load_id = %s", (len(lost), load_id))


def publish_runs(conn, runs, *, snapshot_id, metric_version):
    """Link CollectorRuns to a snapshot that was published before.

    One transaction. Returns the number of runs that were new. The same run again
    changes nothing, and with other results it raises Conflict.
    """
    runs = [check_run(run) for run in runs]
    count = 0
    with _transaction(conn, CANONICAL_ROLE) as cursor:
        found = cursor.execute(
            "SELECT load_id FROM serving.snapshots "
            "WHERE snapshot_id = %s AND metric_version = %s",
            (snapshot_id, metric_version)).fetchone()
        if found is None:
            raise InvalidInput("the snapshot was not published")
        for run in runs:
            key, digest = (found[0], run.run_id), fingerprint(run)
            if cursor.execute(
                    "INSERT INTO collection.runs (load_id, run_id, content_sha256) "
                    "VALUES (%s, %s, %s) ON CONFLICT DO NOTHING RETURNING run_id",
                    (*key, digest)).fetchone():
                _copy(cursor, "collection.run_results", (
                    (*key, item.shard, item.match_id, item.outcome)
                    for item in run.results))
                count += 1
            elif cursor.execute(
                    "SELECT content_sha256 FROM collection.runs "
                    "WHERE load_id = %s AND run_id = %s", key).fetchone() != (digest,):
                raise Conflict("the run was already loaded with other results")
    return count


def publish_recent(conn, sessions, *, after_write=None):
    """Write sessions of path A, one transaction each. Returns their number.

    Every status is recorded. Contributions are replaced as a whole, and only by a
    complete session. An older version of a session raises StaleWriter.
    after_write("written") is called before each commit.
    """
    count = 0
    for session in sessions:
        check_session(session, simulation=False)
        key = {name: getattr(session, name)
               for name in ("shard", "match_id", "revision")}
        ordered = progress(session).ordered  # also checks every time
        digest = fingerprint(_stable(session))
        with _transaction(conn, CANONICAL_ROLE) as cursor:
            published = _touch(cursor, "serving.run_status", key,
                               "published_sha256", session)
            _update(cursor, "serving.run_status", key, {
                name: getattr(session, name)
                for name in ("status", "reason", "truncated", "version")}
                | {"event_count": len(ordered)})
            if session.status == COMPLETE and published != digest:
                _delete(cursor, key, "serving.recent_contributions",
                        "serving.event_ledger")
                _copy(cursor, "serving.recent_contributions", (
                    (*key.values(), *row) for row in recent_rows(session)))
                _copy(cursor, "serving.event_ledger", (
                    (*key.values(), event.event_index, event.event_type,
                     event.event_time, event.digest) for _, event in ordered))
                _update(cursor, "serving.run_status", key, {
                    name: getattr(session, name) for name in (
                        "snapshot_id", "metric_version", "source_type",
                        "tournament_id", "map", "mode", "roster_valid")}
                    | {"match_date": match_date(session.start_at),
                       "published_sha256": digest})
                cursor.execute(
                    "UPDATE serving.run_status SET published_at = now() "
                    "WHERE shard = %s AND match_id = %s AND revision = %s",
                    tuple(key.values()))
            _call(after_write, "written")
        count += 1
    return count


def write_sessions(conn, sessions, *, baseline_min_matches=BASELINE_MIN_MATCHES,
                   after_write=None):
    """Write sessions of path B, one transaction each. Returns their number.

    Runs as a role that cannot write canonical tables. The first write of a session
    pins the active snapshot, or that there is none, and baseline_min_matches. An
    older version of a session raises StaleWriter.
    """
    if type(baseline_min_matches) is not int or baseline_min_matches < 1:
        raise ValueError("baseline_min_matches must be a positive integer")
    count = 0
    for session in sessions:
        check_session(session, simulation=True)
        key = {name: getattr(session, name)
               for name in ("simulation_id", "shard", "match_id")}
        place = progress(session)
        digest = fingerprint(_stable(session))
        with _transaction(conn, SIMULATION_ROLE) as cursor:
            stored = _touch(cursor, "simulation.sessions", key, "state_sha256",
                            session)
            # baseline_min_matches is null only in a row of this transaction.
            cursor.execute("""
                UPDATE simulation.sessions s
                SET baseline_load_id = a.load_id, baseline_min_matches = %s
                FROM serving.active_snapshot a
                WHERE s.simulation_id = %s AND s.shard = %s AND s.match_id = %s
                    AND s.baseline_min_matches IS NULL""",
                (baseline_min_matches, *key.values()))
            _update(cursor, "simulation.sessions", key, {
                name: getattr(session, name)
                for name in ("last_ingestion_at", "topic_lag")})
            if stored != digest:
                _write_session(cursor, key, session, place, digest)
            _call(after_write, "written")
        count += 1
    return count


def _write_session(cursor, key, session, place, digest):
    _delete(cursor, key, "simulation.contributions", "simulation.event_ledger")
    _copy(cursor, "simulation.contributions", (
        (*key.values(), row.window_index, row.phase, row.metric, row.dimension,
         row.n, row.value) for row in session.contributions))
    _copy(cursor, "simulation.event_ledger", (
        (*key.values(), event.event_index, position, event.event_type,
         event.event_time, event.digest, at, event.phase, event.kind, event.team,
         event.victim_team, event.damage)
        for position, (at, event) in enumerate(place.ordered)))
    values = {name: getattr(session, name) for name in (
        "snapshot_id", "metric_version", "definition", "source_type",
        "tournament_id", "map", "mode", "roster_valid", "status", "reason",
        "truncated", "version", "playback_speed", "start_at", "alive",
        "alive_teams", "alive_reason")}
    values |= {name: getattr(place, name) for name in (
        "elapsed_s", "phase", "phase_s", "window_s", "hits", "kills", "damage",
        "window_hits")}
    teams = {event.team for _, event in place.ordered if event.team is not None}
    _update(cursor, "simulation.sessions", key, values | {
        "event_count": len(place.ordered),
        "start_key": instant_key(session.start_at),
        "last_event_at": place.ordered[-1][1].event_time if place.ordered else None,
        "teams": sorted(teams | set(session.teams)),
        "state_sha256": digest})


# Helpers

def _require_idle(conn):
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise ServingError("the connection has an open transaction")


@contextmanager
def _transaction(conn, role):
    """A transaction of its own, so SET LOCAL ROLE ends with it."""
    _require_idle(conn)
    with conn.transaction(), conn.cursor(row_factory=tuple_row) as cursor:
        cursor.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
        yield cursor


def _call(after_write, step):
    if after_write is not None:
        after_write(step)


def _stable(session):
    """The session without what changes between two reads of the same state."""
    return replace(session, last_ingestion_at=None, topic_lag=None)


def _identifier(table):
    return sql.Identifier(*table.split("."))


def _touch(cursor, table, key, digest, session):
    """Create or lock the row of a session and return its stored digest.

    Raises if the row has another revision or a newer version.
    """
    values = {**key, "revision": session.revision}
    stored, version, found = cursor.execute(
        sql.SQL("INSERT INTO {} ({}, synced_at) VALUES ({}, now()) ON CONFLICT ({}) "
                "DO UPDATE SET synced_at = now() "
                "RETURNING revision, version, {}").format(
            _identifier(table), _names(values),
            sql.SQL(", ").join([sql.Placeholder()] * len(values)), _names(key),
            sql.Identifier(digest)), tuple(values.values())).fetchone()
    if stored != values["revision"]:
        raise Conflict("the session is locked to another revision")
    if version is not None and session.version < version:
        raise StaleWriter(f"session version is {version}, not {session.version}")
    return found


def _names(columns):
    return sql.SQL(", ").join(map(sql.Identifier, columns))


def _where(key):
    return sql.SQL(" AND ").join(
        sql.SQL("{} = %s").format(sql.Identifier(name)) for name in key)


def _update(cursor, table, key, values):
    cursor.execute(
        sql.SQL("UPDATE {} SET {} WHERE {}").format(
            _identifier(table),
            sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(name))
                               for name in values), _where(key)),
        (*values.values(), *key.values()))


def _delete(cursor, key, *tables):
    for table in tables:
        cursor.execute(sql.SQL("DELETE FROM {} WHERE {}").format(
            _identifier(table), _where(key)), tuple(key.values()))


def _copy(cursor, table, rows):
    with cursor.copy(sql.SQL("COPY {} ({}) FROM STDIN").format(
            _identifier(table), _names(_COLUMNS[table]))) as copy:
        for row in rows:
            copy.write_row(row)
