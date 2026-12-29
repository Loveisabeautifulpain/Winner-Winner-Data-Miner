"""Durable, idempotent state of one stream in a SQLite file.

The ledger is private data: it has match documents with player names. It stores
no event payloads. Memory only caches sessions that are not released yet and can
be rebuilt from the file at any time.
"""

import fcntl
import json
import sqlite3
import threading
import time
from collections import Counter
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path

from pipelines.normalize.values import dump_json
from pipelines.stream.aggregate import Fact, difference, facts_of, summarize
from pipelines.stream.contract import (
    COMPLETE,
    INCOMPLETE,
    METRIC_VERSION,
    NO_REVIVAL,
    OPEN,
    REVIVAL_RULES,
    SCHEMA_VERSION,
    SIMULATION,
    TOPICS,
    UNKNOWN,
    WINDOW_S,
    Invalid,
    StreamError,
)
from pipelines.stream.envelope import Control, decode
from pipelines.stream.metadata import (
    Metadata,
    contradiction,
    frozen_match,
    load_manifest,
    load_metadata,
)

_LAYOUT = 2  # of the tables below; a ledger with another one is refused
_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (name TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id TEXT PRIMARY KEY, matches TEXT);
CREATE TABLE IF NOT EXISTS revisions ( -- verified metadata only
    shard TEXT, match_id TEXT, revision TEXT, document BLOB NOT NULL,
    map TEXT, mode TEXT, roster_valid INTEGER NOT NULL, players TEXT NOT NULL,
    PRIMARY KEY (shard, match_id, revision));
CREATE TABLE IF NOT EXISTS sessions (
    session_id INTEGER PRIMARY KEY,
    simulation_id TEXT NOT NULL, shard TEXT NOT NULL, match_id TEXT NOT NULL,
    revision TEXT NOT NULL, snapshot_id TEXT NOT NULL,
    metadata_reason TEXT, -- why this session has no metadata, else NULL
    source_type TEXT, tournament_id TEXT, -- verified, NULL without evidence
    status TEXT NOT NULL, reason TEXT, truncated INTEGER,
    version INTEGER NOT NULL,
    event_count INTEGER NOT NULL, has_end INTEGER NOT NULL,
    anchor_time TEXT, anchor_source TEXT, last_event_time TEXT,
    alive INTEGER, alive_teams INTEGER, alive_reason TEXT,
    seen_at REAL NOT NULL, settled_at REAL, released_at REAL,
    UNIQUE (simulation_id, shard, match_id, revision));
CREATE TABLE IF NOT EXISTS events (
    session_id INTEGER, event_index INTEGER, digest TEXT NOT NULL,
    event_type TEXT NOT NULL, event_time TEXT NOT NULL,
    seconds INTEGER NOT NULL, digits TEXT NOT NULL, detail TEXT NOT NULL,
    topic TEXT NOT NULL, partition INTEGER NOT NULL, "offset" INTEGER NOT NULL,
    ingestion_time TEXT NOT NULL, processing_time REAL NOT NULL,
    PRIMARY KEY (session_id, event_index)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS controls (
    session_id INTEGER, control_type TEXT, content TEXT NOT NULL,
    PRIMARY KEY (session_id, control_type));
CREATE TABLE IF NOT EXISTS contributions (
    session_id INTEGER, metric_version TEXT, window_index INTEGER, phase TEXT,
    metric TEXT, dimension TEXT, n INTEGER NOT NULL, value TEXT,
    PRIMARY KEY (session_id, metric_version, window_index, phase, metric,
                 dimension)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS corrections (
    id INTEGER PRIMARY KEY, session_id INTEGER NOT NULL, version INTEGER NOT NULL,
    event_index INTEGER, control_type TEXT, processing_time REAL NOT NULL);
CREATE TABLE IF NOT EXISTS quarantine (
    topic TEXT, partition INTEGER, "offset" INTEGER, reason TEXT NOT NULL,
    processing_time REAL NOT NULL, PRIMARY KEY (topic, partition, "offset"));
CREATE TABLE IF NOT EXISTS batches (
    seq INTEGER PRIMARY KEY, batch_id INTEGER, processing_time REAL NOT NULL,
    "rows" INTEGER NOT NULL, accepted INTEGER NOT NULL,
    duplicates INTEGER NOT NULL, quarantined INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS batch_offsets (
    seq INTEGER, topic TEXT, partition INTEGER, first_offset INTEGER NOT NULL,
    last_offset INTEGER NOT NULL, backlog INTEGER NOT NULL,
    PRIMARY KEY (seq, topic, partition));
CREATE TABLE IF NOT EXISTS lag (
    run_id TEXT, batch_id INTEGER, topic TEXT, partition INTEGER,
    end_offset INTEGER NOT NULL, latest_offset INTEGER NOT NULL,
    lag INTEGER NOT NULL, PRIMARY KEY (run_id, batch_id, topic, partition));
"""
_TABLES = ("batches", "batch_offsets", "lag", "quarantine")
_SESSION_KEY = ("simulation_id", "shard", "match_id", "revision")


class Ledger:
    """The only writer of a ledger file. Safe to call from several threads."""

    def __init__(self, path, mode, *, data_root, manifest_dir, grace_s=300,
                 timeout_s=900, revival_rule=NO_REVIVAL, clock=time.time):
        if mode not in TOPICS or revival_rule not in REVIVAL_RULES:
            raise ValueError("unknown mode or revival rule")
        if not grace_s >= 0 or not timeout_s >= 0:
            raise ValueError("grace_s and timeout_s must not be negative")
        self.mode = mode
        self.data_root, self.manifest_dir = data_root, manifest_dir
        self.grace_s, self.timeout_s = grace_s, timeout_s
        self.revival_rule = revival_rule
        self.clock = clock
        self._active = {}  # session_id -> {event_index: Fact}
        self._mutex = threading.RLock()
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._lock = open(path.with_name(path.name + ".lock"), "w")
        self._db = None
        try:
            try:
                fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise StreamError("the ledger has another writer") from None
            self._db = sqlite3.connect(path, isolation_level=None,
                                       check_same_thread=False)
            path.chmod(0o600)
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA journal_mode = WAL")
            self._db.execute("PRAGMA synchronous = FULL")
            self._db.executescript(_SCHEMA)
            self._check_identity()
        except BaseException:
            self.close()
            raise

    def _check_identity(self):
        identity = dump_json([SCHEMA_VERSION, METRIC_VERSION, self.mode, WINDOW_S,
                              self.revival_rule, _LAYOUT])
        self._db.execute("INSERT OR IGNORE INTO meta VALUES ('identity', ?)",
                         (identity,))
        if self._one("SELECT value FROM meta WHERE name = 'identity'")[0] != identity:
            raise StreamError("the ledger has another schema, mode or rule, "
                              "use a new generation")

    def close(self):
        with self._mutex:
            if self._db is not None:
                self._db.close()
            self._lock.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    # Writing

    def process(self, rows, batch_id=None):
        """Apply one micro-batch in one transaction and return its counts.

        rows have topic, partition, offset, key, value and headers, a list of
        (name, bytes). Applying a row again changes nothing but the batch log.
        """
        rows = sorted(rows, key=lambda row: (
            row["topic"], row["partition"], row["offset"]))
        counts = Counter(rows=len(rows), accepted=0, duplicates=0, quarantined=0)
        with self._transaction():
            now = self.clock()
            self._sweep(now)
            events, controls = {}, {}  # new ones of this batch by session
            for row in rows:
                try:
                    record = decode(self.mode, row["key"], row["value"],
                                    row["headers"])
                    session_id = self._session(record, now)
                    if isinstance(record, Control):
                        new = self._add_control(session_id, record)
                    else:
                        new = self._is_new(session_id, record, events)
                except Invalid as error:
                    counts["quarantined"] += 1
                    self._db.execute(
                        "INSERT OR IGNORE INTO quarantine VALUES (?,?,?,?,?)",
                        (row["topic"], row["partition"], row["offset"],
                         error.reason, now))
                    continue
                if not new:
                    counts["duplicates"] += 1
                    continue
                counts["accepted"] += 1
                if isinstance(record, Control):
                    controls.setdefault(session_id, []).append(record.control_type)
                else:
                    events.setdefault(session_id, {})[record.event_index] = (
                        record, row)
            for session_id in sorted(events.keys() | controls.keys()):
                self._apply(session_id, events.get(session_id, {}),
                            controls.get(session_id, []), now)
            self._sweep(now)
            self._log_batch(batch_id, now, counts, rows)
        return dict(counts)

    def sweep(self):
        """Close sessions whose timeout or grace has passed. Call it regularly."""
        with self._transaction():
            self._sweep(self.clock())

    def record_progress(self, progresses):
        """Store offsets and lag of StreamingQuery.recentProgress."""
        rows = []
        for progress in progresses:
            for source in progress["sources"]:
                end, latest = (_offsets(source.get(name))
                               for name in ("endOffset", "latestOffset"))
                for topic, partitions in latest.items():
                    for partition, offset in partitions.items():
                        at = end.get(topic, {}).get(partition)
                        if at is not None:
                            rows.append((progress["runId"], progress["batchId"],
                                         topic, int(partition), at, offset,
                                         max(offset - at, 0)))
        with self._transaction():
            self._db.executemany(
                "INSERT OR REPLACE INTO lag VALUES (?,?,?,?,?,?,?)", rows)

    @contextmanager
    def _transaction(self):
        with self._mutex:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                yield
                self._db.execute("COMMIT")
            except BaseException:
                self._active.clear()  # may be ahead of the file
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

    def _one(self, query, values=()):
        return self._db.execute(query, values).fetchone()

    def _session(self, record, now):
        """ID of the session of a record. The first valid record creates it.

        A record that contradicts its manifest must not create or change a
        session, or it would lock out the valid records that follow. The source
        in an envelope is only a claim: the session stores it once a manifest
        confirms it, and until then no claim is stored or binds later records.
        """
        origin = record.origin
        source = None if isinstance(record, Control) else (
            record.source_type, record.tournament_id)
        where = "simulation_id = ? AND shard = ? AND match_id = ?"
        values = [origin.simulation_id, origin.shard, origin.match_id]
        if self.mode != SIMULATION:  # a new revision on path A is a new session
            where += " AND revision = ?"
            values.append(origin.revision)
        row = self._one("SELECT * FROM sessions WHERE " + where, values)
        if row is not None and row["revision"] != origin.revision:
            raise Invalid("revision_conflict")
        if (row is None or row["source_type"] is None
                or row["snapshot_id"] != origin.snapshot_id):
            entries = self._manifest(origin.snapshot_id)
            reason = entries is not None and contradiction(
                entries, origin.shard, origin.match_id, origin.revision, source)
            if reason:
                raise Invalid(reason)
        if row is None:
            reason = self._load_metadata(origin, entries)
            row = {"source_type": None, "session_id": self._db.execute("""
                INSERT INTO sessions (simulation_id, shard, match_id, revision,
                    snapshot_id, metadata_reason, status, version, event_count,
                    has_end, seen_at)
                VALUES (?,?,?,?,?,?,?,1,0,0,?)""", (
                    origin.simulation_id, origin.shard, origin.match_id,
                    origin.revision, origin.snapshot_id, reason, OPEN,
                    now)).lastrowid}
        if source is not None:
            if row["source_type"] is None:
                if entries is not None:  # contradiction() has checked the source
                    self._db.execute(
                        "UPDATE sessions SET source_type = ?, tournament_id = ? "
                        "WHERE session_id = ?", (*source, row["session_id"]))
            elif source != (row["source_type"], row["tournament_id"]):
                raise Invalid("source_conflict")
        return row["session_id"]

    def _manifest(self, snapshot_id):
        """Entries of a manifest or None. The file is read only once."""
        row = self._one("SELECT matches FROM snapshots WHERE snapshot_id = ?",
                        (snapshot_id,))
        if row is not None:
            return None if row["matches"] is None else json.loads(row["matches"])
        entries = load_manifest(self.manifest_dir, snapshot_id)
        self._db.execute("INSERT INTO snapshots VALUES (?,?)", (
            snapshot_id, None if entries is None else json.dumps(entries)))
        return entries

    def _load_metadata(self, origin, entries):
        """Why a new session has no metadata, or None if its revision has it.

        Verified metadata is read only once per revision, even after a restart.
        A failure belongs to the session: it must not reach other sessions of the
        revision, and metadata that they verified is no evidence for this one.
        """
        key = origin.shard, origin.match_id, origin.revision
        if entries is not None and self._one(
                "SELECT 1 FROM revisions WHERE shard = ? AND match_id = ? "
                "AND revision = ?", key) is not None:
            return None
        found = load_metadata(self.data_root, entries, *key)
        if found.reason is None:
            self._db.execute("INSERT INTO revisions VALUES (?,?,?,?,?,?,?,?)", (
                *key, found.document, found.map, found.mode, found.roster_valid,
                dump_json(found.players)))
        return found.reason

    def _metadata(self, session):
        if session["metadata_reason"] is not None:
            return Metadata(session["metadata_reason"])
        row = self._one("SELECT * FROM revisions WHERE shard = ? AND match_id = ? "
                        "AND revision = ?", (
                            session["shard"], session["match_id"], session["revision"]))
        return Metadata(
            None, row["document"], row["map"], row["mode"], bool(row["roster_valid"]),
            tuple((key, team) for key, team in json.loads(row["players"])))

    def _is_new(self, session_id, event, batch):
        known = batch.get(session_id, {}).get(event.event_index)
        if known is not None:
            digest = known[0].digest
        else:
            row = self._one("SELECT digest FROM events WHERE session_id = ? "
                            "AND event_index = ?", (session_id, event.event_index))
            if row is None:
                return True
            digest = row["digest"]
        if digest != event.digest:
            raise Invalid("payload_conflict")
        return False

    def _add_control(self, session_id, control):
        content = dump_json(control.content)
        row = self._one("SELECT content FROM controls WHERE session_id = ? "
                        "AND control_type = ?", (session_id, control.control_type))
        if row is not None:
            if row["content"] != content:
                raise Invalid("control_conflict")
            return False
        self._db.execute("INSERT INTO controls VALUES (?,?,?)",
                         (session_id, control.control_type, content))
        return True

    def _apply(self, session_id, events, controls, now):
        session = self._one("SELECT * FROM sessions WHERE session_id = ?",
                            (session_id,))
        key = session["shard"], session["match_id"]
        metadata = self._metadata(session)
        facts = self._facts(session_id)
        if events:
            details = facts_of([(index, event.element)
                                for index, (event, _) in sorted(events.items())],
                               metadata, *key)
        for index, (event, row) in events.items():
            at = event.at
            facts[index] = Fact(at.seconds, at.digits, at.text, event.event_type,
                                details[index])
            self._db.execute(
                "INSERT INTO events VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (session_id, index, event.digest, event.event_type, at.text,
                 at.seconds, at.digits, dump_json(details[index]), row["topic"],
                 row["partition"], row["offset"], event.ingestion_time, now))

        summary = summarize(facts, metadata, *key, self.revival_rule)
        self._write_contributions(session_id, summary.contributions)
        known = {row["control_type"]: json.loads(row["content"])
                 for row in self._db.execute(
                     "SELECT * FROM controls WHERE session_id = ?", (session_id,))}
        reason = difference(summary, known)
        released, version = session["released_at"], session["version"]
        if released is None:
            self._active[session_id] = facts
            status = OPEN if reason else COMPLETE
        else:  # a correction: publish a new version and release at once
            self._active.pop(session_id, None)
            status = INCOMPLETE if reason else COMPLETE
            version += 1
            self._db.executemany(
                "INSERT INTO corrections (session_id, version, event_index, "
                "control_type, processing_time) VALUES (?,?,?,?,?)",
                [(session_id, version, index, None, now) for index in sorted(events)]
                + [(session_id, version, None, name, now) for name in controls])
        ended = bool(known) or released is not None
        self._db.execute("""
            UPDATE sessions SET status = ?, reason = ?, truncated = ?, version = ?,
                event_count = ?, has_end = ?, anchor_time = ?, anchor_source = ?,
                last_event_time = ?, alive = ?, alive_teams = ?, alive_reason = ?,
                seen_at = ?, settled_at = ?
            WHERE session_id = ?""", (
                status, reason, not summary.has_end if ended else None, version,
                summary.count, summary.has_end, summary.anchor,
                summary.anchor_source, summary.last_event_time, summary.alive,
                summary.alive_teams, summary.alive_reason, now,
                None if reason else now, session_id))

    def _facts(self, session_id):
        """Facts from memory, or from the file after a restart or release."""
        if session_id in self._active:
            return self._active[session_id]
        return {row["event_index"]: Fact(
                    row["seconds"], row["digits"], row["event_time"],
                    row["event_type"], json.loads(row["detail"]))
                for row in self._db.execute(
                    "SELECT * FROM events WHERE session_id = ?", (session_id,))}

    def _write_contributions(self, session_id, wanted):
        """Write absolute values, and only of the windows that changed."""
        stored = {
            (row["window_index"], row["phase"], row["metric"], row["dimension"]):
            (row["n"], row["value"]) for row in self._db.execute(
                "SELECT * FROM contributions WHERE session_id = ? "
                "AND metric_version = ?", (session_id, METRIC_VERSION))}
        self._db.executemany(
            "DELETE FROM contributions WHERE session_id = ? AND metric_version = ? "
            "AND window_index = ? AND phase = ? AND metric = ? AND dimension = ?",
            [(session_id, METRIC_VERSION, *key) for key in stored.keys() - wanted.keys()])
        self._db.executemany(
            "INSERT OR REPLACE INTO contributions VALUES (?,?,?,?,?,?,?,?)",
            [(session_id, METRIC_VERSION, *key, *value)
             for key, value in wanted.items() if stored.get(key) != value])

    def _sweep(self, now):
        for row in self._db.execute(
                "SELECT session_id, settled_at, seen_at, has_end FROM sessions "
                "WHERE released_at IS NULL").fetchall():
            if row["settled_at"] is not None:
                if now - row["settled_at"] < self.grace_s:
                    continue
                status = COMPLETE
            elif now - row["seen_at"] >= self.timeout_s:
                status = INCOMPLETE  # reason still says what is missing
            else:
                continue
            self._db.execute(
                "UPDATE sessions SET status = ?, truncated = ?, released_at = ? "
                "WHERE session_id = ?",
                (status, not row["has_end"], now, row["session_id"]))
            self._active.pop(row["session_id"], None)

    def _log_batch(self, batch_id, now, counts, rows):
        seq = self._db.execute(
            'INSERT INTO batches (batch_id, processing_time, "rows", accepted, '
            "duplicates, quarantined) VALUES (?,?,?,?,?,?)",
            (batch_id, now, counts["rows"], counts["accepted"],
             counts["duplicates"], counts["quarantined"])).lastrowid
        offsets = {}
        for row in rows:
            offsets.setdefault((row["topic"], row["partition"]), []).append(
                row["offset"])
        self._db.executemany(
            "INSERT INTO batch_offsets VALUES (?,?,?,?,?,?)",
            [(seq, *key, min(found), max(found), len(found))
             for key, found in offsets.items()])

    # Reading

    @property
    def active_sessions(self):
        """Number of sessions held in memory."""
        with self._mutex:
            return len(self._active)

    def rows(self, table):
        """Rows of batches, batch_offsets, lag or quarantine as dicts."""
        if table not in _TABLES:
            raise ValueError("unknown table " + str(table))
        return self._read(f"SELECT * FROM {table} ORDER BY 1, 2, 3, 4")

    def sessions(self):
        """State of every session with map, mode and totals."""
        with self._mutex:
            found = self._read("""
                SELECT s.*, r.map, r.mode, r.roster_valid
                FROM sessions s LEFT JOIN revisions r
                    ON s.metadata_reason IS NULL AND r.shard = s.shard
                    AND r.match_id = s.match_id AND r.revision = s.revision
                ORDER BY s.simulation_id, s.shard, s.match_id, s.revision""")
            totals = {}
            for row in self._read("SELECT * FROM contributions"):
                n, value = totals.get((row["session_id"], row["metric"]), (0, 0))
                totals[row["session_id"], row["metric"]] = (
                    n + row["n"], value + Decimal(row["value"] or 0))
        for session in found:
            session_id = session.pop("session_id")
            known = session["roster_valid"] = bool(session["roster_valid"])
            session["has_end"] = bool(session["has_end"])
            if session["truncated"] is not None:
                session["truncated"] = bool(session["truncated"])
            for name in ("source_type", "map", "mode"):
                session[name] = session[name] or UNKNOWN
            hits, damage = totals.get((session_id, "hits"), (0, Decimal(0)))
            kills = totals.get((session_id, "kills"), (0, 0))[0]
            session.update(hits=hits if known else None,
                           damage=damage if known else None,
                           kills=kills if known else None)
        return found

    def contributions(self):
        """One dict per session, window, phase, metric and dimension.

        window_start_s is relative to anchor_time of the session.
        """
        found = self._read("""
            SELECT s.simulation_id, s.shard, s.match_id, s.revision, s.version,
                   c.metric_version, c.window_index, c.phase, c.metric,
                   c.dimension, c.n, c.value
            FROM contributions c JOIN sessions s USING (session_id)
            ORDER BY 1, 2, 3, 4, 7, 8, 9, 10""")
        for row in found:
            row["window_start_s"] = row["window_index"] * WINDOW_S
            row["value"] = None if row["value"] is None else Decimal(row["value"])
        return found

    def events(self):
        """Distinct accepted events with their position and latency fields."""
        return self._read("""
            SELECT s.simulation_id, s.shard, s.match_id, s.revision,
                   e.event_index, e.event_type, e.event_time, e.digest, e.topic,
                   e.partition, e."offset", e.ingestion_time, e.processing_time
            FROM events e JOIN sessions s USING (session_id)
            ORDER BY 1, 2, 3, 4, 5""")

    def corrections(self):
        return self._read("""
            SELECT s.simulation_id, s.shard, s.match_id, s.revision, c.version,
                   c.event_index, c.control_type, c.processing_time
            FROM corrections c JOIN sessions s USING (session_id) ORDER BY c.id""")

    def runs(self):
        """Status of every simulation over all matches of its snapshot.

        complete needs every match of the manifest to be complete in the revision
        that the manifest pins. Without the manifest the matches are not known,
        so the status is unknown.
        """
        with self._mutex:
            now = self.clock()
            matches = {row["snapshot_id"]: row["matches"]
                       for row in self._read("SELECT * FROM snapshots")}
            groups = {}
            for row in self._read("SELECT * FROM sessions WHERE simulation_id <> '' "
                                  "ORDER BY simulation_id, session_id"):
                groups.setdefault(row["simulation_id"], []).append(row)
        found = []
        for simulation_id, sessions in groups.items():
            stored = matches[sessions[0]["snapshot_id"]]
            expected = stored and {frozen_match(entry) for entry in json.loads(stored)}
            seen = {(row["shard"], row["match_id"], row["revision"])
                    for row in sessions}
            states = {row["status"] for row in sessions}
            idle = now - max(row["seen_at"] for row in sessions) >= self.timeout_s
            if INCOMPLETE in states:
                status = INCOMPLETE
            elif OPEN in states:
                status = OPEN
            elif expected is None:
                status = UNKNOWN
            elif seen == expected:
                status = COMPLETE
            else:
                status = INCOMPLETE if idle or seen - expected else OPEN
            found.append({
                "simulation_id": simulation_id, "status": status,
                "matches_expected": None if expected is None else len(expected),
                "matches_seen": len(seen)})
        return found

    def logical_state(self):
        """Everything that must not depend on batches, retries or restarts."""
        volatile = ("seen_at", "settled_at", "released_at", "processing_time",
                    "version", "ingestion_time", "topic", "partition", "offset")
        return {name: [{key: value for key, value in row.items()
                        if key not in volatile} for row in rows]
                for name, rows in (("sessions", self.sessions()),
                                   ("contributions", self.contributions()),
                                   ("events", self.events()))}

    def _read(self, query):
        with self._mutex:
            return [dict(row) for row in self._db.execute(query)]


def _offsets(value):
    """{topic: {partition: offset}} of a progress field."""
    if isinstance(value, str):
        value = json.loads(value)
    return value or {}
