"""Read a TASK-007 batch and a TASK-009 ledger. Never Bronze, never payloads."""

import hashlib
import json
import sqlite3
from contextlib import closing
from decimal import ROUND_HALF_UP, Context, Decimal
from pathlib import Path

import pyarrow
import pyarrow.parquet

from pipelines.normalize.values import dump_json, parse_instant
from pipelines.stream.contract import (
    METRIC_VERSION,
    SCHEMA_VERSION,
    SIMULATION,
    TOPICS,
    UNKNOWN,
    WINDOW_S,
)
from services.serving.contract import (
    HIT,
    KILL,
    CollectorRun,
    CombatFact,
    Contribution,
    FailedMatch,
    GoldMatch,
    GoldSnapshot,
    InvalidInput,
    Participant,
    Quality,
    RunResult,
    StreamEvent,
    StreamSession,
    Team,
    Timeline,
    WindowContribution,
    check_run,
    elapsed,
    phase_spans,
)

_LEDGER_LAYOUT = 2  # of pipelines/stream/ledger.py
_SCALE = Decimal("1e-9")  # of damage in Gold and in the ledger
_WIDE = Context(prec=400)
_TIMELINE_EVENTS = [
    [("valid_for_combat", "=", True)],
    [("event_type", "in", ["LogPhaseChange", "LogPlayerKillV2"])],
]


def load_batch(batch_path):
    """GoldSnapshot of a batch directory whose files agree with its manifest."""
    try:
        return _load_batch(Path(batch_path))
    except (OSError, ValueError, KeyError, TypeError, pyarrow.ArrowException) as error:
        raise InvalidInput(
            "batch is not readable: " + type(error).__name__) from error


def _load_batch(root):
    manifest = json.loads((root / "manifest.json").read_text("ascii"))
    files = manifest["files"]
    _verify_files(root, files)

    def rows(table, *columns, filters=None):
        """{(shard, match_id): [row]} of some columns of a table."""
        found = {}
        for name in sorted(files):
            if name.startswith(table + "/"):
                # The partition columns only repeat values of the rows.
                part = pyarrow.parquet.read_table(
                    root / name, columns=["shard", "match_id", *columns],
                    filters=filters, partitioning=None)
                for row in part.to_pylist():
                    key = row.pop("shard"), row.pop("match_id")
                    found.setdefault(key, []).append(row)
        return found

    entries = {(entry["shard"], entry["match_id"]): entry
               for entry in manifest["matches"]}
    usable = {key for key, entry in entries.items()
              if entry["status"] == "normalized"}
    matches = rows("silver/matches", "source_type", "tournament_id", "map", "mode",
                   "roster_valid", "created_at", "start_at", "end_at", "duration_s")
    contributions = rows("gold/contributions", "phase", "metric", "dimension",
                         "subdimension", "n", "value", "status", "reason")
    if not matches.keys() == contributions.keys() == usable:
        raise InvalidInput("matches differ from the batch manifest")
    participants = rows("silver/participants", "participant_id", "player_key",
                        "team_id", "kind", "survival_s")
    teams = rows("silver/teams", "team_id", "rank")
    quality = rows("silver/quality", "feature", "event_type", "eligible", "reason",
                   "input_count", "accepted_count", "rejected_count")
    events = rows("silver/events", "event_index", "event_type", "event_at", "phase",
                  "valid_for_combat", "attacker_team", "damage",
                  filters=_TIMELINE_EVENTS)
    kills = rows("silver/kill_events", "event_index", "killer_key", "victim_key")

    found = []
    for key in sorted(usable):
        match, = matches[key]
        entry = entries[key]
        match["map"] = match["map"] or UNKNOWN
        match["mode"] = match["mode"] or UNKNOWN
        found.append(GoldMatch(
            *key, f"{entry['match_sha256']}.{entry['telemetry_sha256']}",
            tuple(Contribution(**row) for row in contributions[key]), **match,
            participants=tuple(Participant(**row)
                               for row in participants.get(key, ())),
            teams=tuple(Team(**row) for row in teams.get(key, ())),
            quality=tuple(Quality(**row) for row in quality.get(key, ())),
            timeline=_timeline(match, events.get(key, ()), kills.get(key, ()),
                               participants.get(key, ()))))
    config = manifest["config"]
    version = hashlib.sha256(dump_json(config).encode()).hexdigest()[:12]
    return GoldSnapshot(
        manifest["snapshot_id"], f"{manifest['batch_version']}.{version}",
        tuple(found),
        failed=tuple(FailedMatch(*key, entries[key]["stage"], entries[key]["reason"])
                     for key in sorted(entries.keys() - usable)),
        definition=f"{config['hit_rule']}+{config['kill_rule']}",
        batch_id=manifest["batch_id"])


def _verify_files(root, files):
    paths = {path.relative_to(root).as_posix(): path
             for path in root.rglob("*.parquet")}
    if paths.keys() != files.keys():
        raise InvalidInput("batch files differ from their manifest")
    for name, path in paths.items():
        digest = hashlib.sha256()
        with open(path, "rb") as file:
            for chunk in iter(lambda: file.read(1 << 20), b""):
                digest.update(chunk)
        if path.is_symlink() or digest.hexdigest() != files[name]["sha256"]:
            raise InvalidInput("batch checksum mismatch")


def _timeline(match, events, kills, participants):
    """Facts of the baseline, or None without start, end and a valid roster.

    event_at can be null. A hit or kill that Gold counts but that has no time leaves
    no usable timeline. A phase marker without time could end any phase, so the match
    then has facts but no phases. Neither changes the contributions of the match.
    """
    start, end = parse_instant(match["start_at"]), parse_instant(match["end_at"])
    if start is None or end is None or not match["roster_valid"]:
        return None
    team_of = {row["player_key"]: row["team_id"] for row in participants
               if row["player_key"] is not None}
    killers = {row["event_index"]: row for row in kills}
    timed = sorted(((parse_instant(row["event_at"]), row) for row in events),
                   key=lambda item: (() if item[0] is None else item[0].order,
                                     item[1]["event_index"]))
    facts, markers = [], []
    for at, row in timed:
        place = None if at is None else elapsed(at, start)
        index, phase = row["event_index"], row["phase"]
        if row["event_type"] == "LogPhaseChange":
            markers.append((place, phase))
        elif row["valid_for_combat"]:
            damage = Decimal(repr(row["damage"])).quantize(
                _SCALE, rounding=ROUND_HALF_UP, context=_WIDE)
            facts.append(CombatFact(index, HIT, place, phase, row["attacker_team"],
                                    damage))
        elif index in killers:
            killer = team_of.get(killers[index]["killer_key"])
            victim = team_of.get(killers[index]["victim_key"])
            if None not in (killer, victim) and killer != victim:
                facts.append(CombatFact(index, KILL, place, phase, killer))
    if any(fact.elapsed_s is None for fact in facts):
        return None
    if any(place is None for place, _ in markers):
        return Timeline(tuple(facts))
    return Timeline(tuple(facts), phase_spans(markers, elapsed(end, start)))


def load_run(results_path):
    """CollectorRun of a finished runs/{run_id}/results.jsonl.

    The run ID is the name of the directory. An empty file is a run without results.
    """
    path = Path(results_path)
    try:
        rows = [json.loads(line) for line in path.read_bytes().splitlines()]
        results = tuple(RunResult(row["shard"], row["match_id"], row["outcome"])
                        for row in rows)
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise InvalidInput(
            "run results are not readable: " + type(error).__name__) from None
    return check_run(CollectorRun(path.parent.name, results))


def read_ledger(path, mode, *, playback_speeds=None):
    """Yield the StreamSessions of a ledger in the order they were first seen.

    Works while the stream is running: all rows come from one read transaction.
    playback_speeds maps simulation_id to speed, because the ledger has no speed.
    """
    if mode not in TOPICS:
        raise ValueError("unknown mode")
    try:
        # A ledger in WAL mode cannot always be opened with mode=ro.
        db = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=rw", uri=True,
                             isolation_level=None)
    except sqlite3.Error:
        raise InvalidInput("ledger is not readable") from None
    with closing(db):
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA query_only = ON")
            db.execute("BEGIN")
            identity = json.loads(db.execute(
                "SELECT value FROM meta WHERE name = 'identity'").fetchone()[0])
        except (sqlite3.Error, TypeError, ValueError):
            raise InvalidInput("ledger is not readable") from None
        if identity[:4] != [SCHEMA_VERSION, METRIC_VERSION, mode, WINDOW_S] \
                or identity[-1] != _LEDGER_LAYOUT:
            raise InvalidInput("ledger has another mode, schema or layout")
        lag = db.execute("""
            SELECT sum(lag) FROM lag WHERE rowid IN (
                SELECT max(rowid) FROM lag GROUP BY topic, partition)""").fetchone()[0]
        for row in db.execute("""
                SELECT s.*, r.map, r.mode, r.roster_valid, r.players
                FROM sessions s LEFT JOIN revisions r
                    ON s.metadata_reason IS NULL AND r.shard = s.shard
                    AND r.match_id = s.match_id AND r.revision = s.revision
                ORDER BY s.session_id""").fetchall():
            speed = (playback_speeds or {}).get(row["simulation_id"])
            yield _session(db, row, lag, speed if mode == SIMULATION else None)


def _session(db, row, lag, speed):
    valid = bool(row["roster_valid"])
    players = json.loads(row["players"]) if valid else []
    team_of = {key: team for key, team in players if key is not None}
    stored = db.execute("SELECT * FROM events WHERE session_id = ?",
                        (row["session_id"],)).fetchall()
    stored.sort(key=lambda e: (e["seconds"], e["digits"], e["event_index"]))
    events, phase, starts = [], UNKNOWN, 0
    for event in stored:
        detail = json.loads(event["detail"])
        phase = detail.get("phase", phase)
        starts += event["event_type"] == "LogMatchStart"
        combat = {}
        if "hit" in detail:
            team, damage = detail["hit"]
            combat = {"kind": HIT, "team": team, "damage": Decimal(damage)}
        elif "kill" in detail:
            team, victim = detail["kill"]
            combat = {"kind": KILL, "team": team, "victim_team": team_of.get(victim)}
        events.append(StreamEvent(
            event["event_index"], event["event_type"], event["event_time"],
            event["digest"], phase, **combat))
    ingested = [event["ingestion_time"] for event in stored]
    contributions = tuple(
        WindowContribution(c["window_index"], c["phase"], c["metric"],
                           c["dimension"], c["n"],
                           None if c["value"] is None else Decimal(c["value"]))
        for c in db.execute(
            "SELECT * FROM contributions WHERE session_id = ? "
            "AND metric_version = ?", (row["session_id"], METRIC_VERSION)))
    return StreamSession(
        row["shard"], row["match_id"], row["revision"], row["status"],
        tuple(events), contributions, simulation_id=row["simulation_id"],
        snapshot_id=row["snapshot_id"], source_type=row["source_type"] or UNKNOWN,
        tournament_id=row["tournament_id"], map=row["map"] or UNKNOWN,
        mode=row["mode"] or UNKNOWN, roster_valid=valid, reason=row["reason"],
        truncated=None if row["truncated"] is None else bool(row["truncated"]),
        version=row["version"],
        # Like Silver, a match with several starts has no verified start.
        start_at=row["anchor_time"]
        if row["anchor_source"] == "match_start" and starts == 1 else None,
        teams=tuple(sorted({team for _, team in players if team is not None})),
        alive=row["alive"], alive_teams=row["alive_teams"],
        alive_reason=row["alive_reason"], playback_speed=speed,
        last_ingestion_at=max(
            ingested, key=lambda text: parse_instant(text).order, default=None),
        topic_lag=lag)
