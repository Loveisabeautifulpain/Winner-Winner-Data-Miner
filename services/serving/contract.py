"""Input records of the serving layer and the checks before anything is written."""

import hashlib
import re
from collections import Counter
from dataclasses import dataclass, fields, is_dataclass
from decimal import Context, Decimal

from pipelines.normalize.values import dump_json, parse_instant
from pipelines.stream.contract import (
    COMPLETE,
    INCOMPLETE,
    METRIC_VERSION,
    OPEN,
    UNKNOWN,
    WINDOW_S,
)

LAYOUT = 1  # of db/serving.sql
TOTAL = "*"
# Rules of a hit and a kill. The stream uses the same normalization as the batch.
DEFINITION = "valid_for_combat_v1+linked_opposing_teams_v1"
# Proposed default, not calibrated.
BASELINE_MIN_MATCHES = 5

HIT, KILL = "hit", "kill"
_BATCH_COMBAT = {"team_damage": HIT, "team_kills": KILL}
_STREAM_COMBAT = {"hits": HIT, "kills": KILL}
COMPLETED = "complete"
OUTCOMES = (COMPLETED, "skipped", "failed", "pending")
_REVISION = re.compile(r"[0-9a-f]{64}\.[0-9a-f]{64}")
_COMPONENT = re.compile(r"[A-Za-z0-9_-]+")  # of a Bronze path
_EXACT = Context(prec=400)
_ZERO = Decimal(0)


class ServingError(Exception):
    """Nothing was written. Holds codes and counts, never payload."""


class InvalidInput(ServingError):
    """The records do not reconcile or belong to the other path."""


class StaleWriter(ServingError):
    """A newer generation, or a newer version of the session, was already written."""


class Conflict(ServingError):
    """The same key was already written with other content."""


@dataclass(frozen=True)
class Contribution:
    """One Gold contribution of a match, as in pipelines/spark."""

    phase: str
    metric: str
    dimension: str
    n: int
    value: Decimal = None
    subdimension: str = TOTAL
    status: str = "available"
    reason: str = None


@dataclass(frozen=True)
class Participant:
    participant_id: str
    player_key: str = None
    team_id: str = None
    kind: str = UNKNOWN
    survival_s: float = None


@dataclass(frozen=True)
class Team:
    team_id: str
    rank: int = None


@dataclass(frozen=True)
class Quality:
    feature: str
    event_type: str
    eligible: bool
    reason: str
    input_count: int
    accepted_count: int
    rejected_count: int


@dataclass(frozen=True)
class CombatFact:
    """A valid hit or a credited kill. elapsed_s counts from the match start."""

    event_index: int
    kind: str  # hit or kill
    elapsed_s: Decimal
    phase: str
    team: str
    damage: Decimal = None


@dataclass(frozen=True)
class PhaseSpan:
    phase: str
    begin_s: Decimal
    end_s: Decimal


@dataclass(frozen=True)
class Timeline:
    facts: tuple = ()
    phases: tuple = ()


@dataclass(frozen=True)
class GoldMatch:
    """timeline None keeps the match out of every baseline."""

    shard: str
    match_id: str
    revision: str
    contributions: tuple
    source_type: str = "steam"
    tournament_id: str = None
    map: str = UNKNOWN
    mode: str = UNKNOWN
    roster_valid: bool = True
    created_at: str = None
    start_at: str = None
    end_at: str = None
    duration_s: float = None
    source_bytes: int = None
    participants: tuple = ()
    teams: tuple = ()
    quality: tuple = ()
    timeline: Timeline = None


@dataclass(frozen=True)
class FailedMatch:
    shard: str
    match_id: str
    stage: str
    reason: str


@dataclass(frozen=True)
class GoldSnapshot:
    snapshot_id: str
    metric_version: str
    matches: tuple
    failed: tuple = ()
    definition: str = DEFINITION
    batch_id: str = None


@dataclass(frozen=True)
class RunResult:
    """Final result of one pair in runs/{run_id}/results.jsonl."""

    shard: str
    match_id: str
    outcome: str  # one of OUTCOMES


@dataclass(frozen=True)
class CollectorRun:
    run_id: str
    results: tuple = ()


@dataclass(frozen=True)
class WindowContribution:
    """One contribution of the TASK-009 ledger. Metrics: events, hits, kills."""

    window_index: int
    phase: str
    metric: str
    dimension: str
    n: int
    value: Decimal = None


@dataclass(frozen=True)
class StreamEvent:
    """phase includes the change that the event itself makes.

    kind is hit, kill or None. A kill without team is not credited.
    """

    event_index: int
    event_type: str
    event_time: str
    digest: str
    phase: str = UNKNOWN
    kind: str = None
    team: str = None
    victim_team: str = None
    damage: Decimal = None


@dataclass(frozen=True)
class StreamSession:
    """State of one match on path A (simulation_id "") or path B.

    start_at is the verified LogMatchStart, else None. teams is the roster.
    """

    shard: str
    match_id: str
    revision: str
    status: str
    events: tuple
    contributions: tuple
    simulation_id: str = ""
    snapshot_id: str = None
    source_type: str = UNKNOWN
    tournament_id: str = None
    map: str = UNKNOWN
    mode: str = UNKNOWN
    roster_valid: bool = True
    reason: str = None
    truncated: bool = None
    version: int = 1
    start_at: str = None
    teams: tuple = ()
    alive: int = None
    alive_teams: int = None
    alive_reason: str = None
    playback_speed: float = None
    last_ingestion_at: str = None
    topic_lag: int = None
    metric_version: str = METRIC_VERSION
    definition: str = DEFINITION


@dataclass(frozen=True)
class Progress:
    """Position of a session at its last event."""

    ordered: tuple  # (elapsed_s or None, StreamEvent) by time and index
    hits: int
    kills: int
    damage: Decimal
    elapsed_s: Decimal = None
    phase: str = UNKNOWN
    phase_s: Decimal = None
    window_s: Decimal = None
    window_hits: int = None


# Time

def instant(text):
    found = parse_instant(text)
    if found is None:
        raise InvalidInput("invalid time")
    return found


def instant_key(text):
    """Text that sorts like the instant, with every digit of the source."""
    if text is None:
        return None
    found = instant(text)
    return found.text[:19] + "." + found.digits.ljust(30, "0")


def elapsed(at, start):
    """Exact seconds between two instants."""
    return _EXACT.subtract(_seconds(at), _seconds(start))


def _seconds(at):
    return _EXACT.add(Decimal(at.seconds), Decimal("0." + (at.digits or "0")))


def match_date(*texts):
    """UTC date of the first known time."""
    for text in texts:
        if text is not None:
            return instant(text).text[:10]
    return None


def phase_spans(markers, end_s):
    """Spans of the known phases until end_s.

    markers are (elapsed_s, phase) in event order. A phase that comes back has no
    single "second in the phase", so it gets no span. Neither does a phase that the
    next marker ends at the same instant. So a span without length is always the last
    one, and session_view needs no marker index to order facts at the end of a span.
    """
    runs = []
    for at, phase in markers:
        if not runs or runs[-1][1] != phase:
            runs.append((max(at, _ZERO), phase))
    count = Counter(phase for _, phase in runs)
    ends = [at for at, _ in runs[1:]] + [None]  # None: no marker ends the last one
    return tuple(
        PhaseSpan(phase, begin, end_s if end is None else min(end, end_s))
        for (begin, phase), end in zip(runs, ends)
        if phase != UNKNOWN and count[phase] == 1 and begin <= end_s
        and (end is None or begin < end))


# Checks

def exact_sum(values):
    total = _ZERO
    for value in values:
        total = _EXACT.add(total, value)
    return total


def fingerprint(record):
    """Digest of a record that ignores the order of its rows."""
    return hashlib.sha256(dump_json(_canonical(record)).encode()).hexdigest()


def _canonical(value):
    if is_dataclass(value):
        return [_canonical(getattr(value, field.name)) for field in fields(value)]
    if isinstance(value, (tuple, list)):
        return sorted((_canonical(item) for item in value), key=dump_json)
    if isinstance(value, Decimal):
        return format(_EXACT.normalize(value), "f")
    return value


def check_snapshot(snapshot):
    """Raise InvalidInput unless every match reconciles with itself."""
    _names(snapshot.snapshot_id, snapshot.metric_version, snapshot.definition)
    if not snapshot.matches:
        raise InvalidInput("snapshot without matches")
    keys = [(item.shard, item.match_id)
            for item in (*snapshot.matches, *snapshot.failed)]
    if len(set(keys)) != len(keys):
        raise InvalidInput("snapshot repeats a match")
    for match in snapshot.matches:
        _check_match(match)


def _check_match(match):
    _check_origin(match)
    seen = set()
    for row in match.contributions:
        _names(row.phase, row.metric, row.dimension, row.subdimension)
        if row.status == "available":
            _amount(row.n, row.value)
        elif (row.n, row.value) != (None, None) or not row.reason:
            raise InvalidInput("unavailable contribution with a value")
        seen.add((row.phase, row.metric, row.dimension, row.subdimension))
    if len(seen) != len(match.contributions):
        raise InvalidInput("contribution key repeats")
    if [(row.phase, row.dimension, row.subdimension, row.n)
            for row in match.contributions if row.metric == "matches"] \
            != [(TOTAL, TOTAL, TOTAL, 1)]:
        raise InvalidInput("a match needs one contribution matches with n = 1")
    combat = _combat((_BATCH_COMBAT.get(row.metric), row)
                     for row in match.contributions)
    if combat and not match.roster_valid:
        raise InvalidInput("team contributions without a valid roster")
    if match.timeline is not None:
        if match.start_at is None or match.end_at is None or not match.roster_valid:
            raise InvalidInput("timeline without start, end or roster")
        if instant_key(match.end_at) <= instant_key(match.start_at):
            raise InvalidInput("end is not after start")
        if _facts(match.timeline.facts) != combat:
            raise InvalidInput("timeline differs from contributions")


def check_session(session, simulation):
    """Raise InvalidInput unless a session belongs to the path and reconciles."""
    if not isinstance(session.simulation_id, str) \
            or bool(session.simulation_id) != simulation:
        raise InvalidInput("session belongs to the other path")
    _check_origin(session)
    _names(session.metric_version, session.definition)
    if session.status not in (OPEN, COMPLETE, INCOMPLETE):
        raise InvalidInput("unknown session status")
    if len({event.event_index for event in session.events}) != len(session.events):
        raise InvalidInput("event_index repeats")
    if sum(row.n for row in session.contributions if row.metric == "events") \
            != len(session.events):
        raise InvalidInput("events differ from contributions")
    credited = [event for event in session.events
                if event.kind == HIT or event.kind == KILL and event.team is not None]
    combat = _combat((_STREAM_COMBAT.get(row.metric), row)
                     for row in session.contributions)
    if _facts(credited) != combat:
        raise InvalidInput("combat events differ from contributions")
    if combat and not session.roster_valid:
        raise InvalidInput("team contributions without a valid roster")


def check_run(run):
    """The run with one result for each pair. Raises InvalidInput if two differ."""
    found = {}
    for name in (run.run_id, *(name for item in run.results
                               for name in (item.shard, item.match_id))):
        if not isinstance(name, str) or not _COMPONENT.fullmatch(name):
            raise InvalidInput("invalid run, shard or match ID")
    for item in run.results:
        if item.outcome not in OUTCOMES:
            raise InvalidInput("unknown outcome")
        if found.setdefault((item.shard, item.match_id), item) != item:
            raise InvalidInput("a run has two final results for one match")
    return CollectorRun(run.run_id, tuple(found.values()))


def _check_origin(record):
    _names(record.shard, record.match_id, record.map, record.mode)
    if not isinstance(record.revision, str) \
            or not _REVISION.fullmatch(record.revision):
        raise InvalidInput("invalid revision")
    if record.source_type not in ("steam", "tournament", UNKNOWN) \
            or record.tournament_id is not None and record.source_type != "tournament":
        raise InvalidInput("invalid source")


def _names(*values):
    if any(not isinstance(value, str) or not value for value in values):
        raise InvalidInput("missing name")


def _amount(n, value):
    if type(n) is not int or n < 0:
        raise InvalidInput("invalid count")
    if value is not None and not (isinstance(value, Decimal) and value.is_finite()):
        raise InvalidInput("invalid value")


def _combat(rows):
    """{(kind, phase, team): (n, damage)} of (kind or None, contribution)."""
    found = {}
    for kind, row in rows:
        if kind is None:
            continue
        _amount(row.n, row.value)
        if kind == HIT and row.value is None:
            raise InvalidInput("hits without damage")
        n, damage = found.get((kind, row.phase, row.dimension), (0, _ZERO))
        found[kind, row.phase, row.dimension] = (
            n + row.n, exact_sum((damage, row.value if kind == HIT else _ZERO)))
    return {key: total for key, total in found.items() if total != (0, 0)}


def _facts(facts):
    """The same totals from single facts or events."""
    found = {}
    for fact in facts:
        if fact.kind not in (HIT, KILL) or fact.team is None:
            raise InvalidInput("combat fact without kind or team")
        damage = fact.damage if fact.kind == HIT else _ZERO
        _amount(1, damage)
        if damage is None or fact.kind == KILL and fact.damage is not None:
            raise InvalidInput("damage belongs to hits only")
        n, total = found.get((fact.kind, fact.phase, fact.team), (0, _ZERO))
        found[fact.kind, fact.phase, fact.team] = n + 1, exact_sum((total, damage))
    return found


# Calculation

def recent_rows(session):
    """(phase, metric, dimension, n, value) of path A in the form of Gold."""
    names = {kind: metric for metric, kind in _BATCH_COMBAT.items()}
    combat = _combat((_STREAM_COMBAT.get(row.metric), row)
                     for row in session.contributions)
    return [(TOTAL, "matches", TOTAL, 1, None)] + [
        (phase, names[kind], team, n, damage if kind == HIT else None)
        for (kind, phase, team), (n, damage) in sorted(combat.items())]


def progress(session):
    """Order the events of a session and find its position."""
    timed = sorted(((instant(event.event_time), event) for event in session.events),
                   key=lambda item: (item[0].order, item[1].event_index))
    start = None if session.start_at is None else instant(session.start_at)
    ordered = tuple((None if start is None else elapsed(at, start), event)
                    for at, event in timed)
    hits = [(at, event) for at, event in ordered if event.kind == HIT]
    totals = {
        "ordered": ordered, "hits": len(hits),
        "kills": sum(event.kind == KILL and event.team is not None
                     for _, event in ordered),
        "damage": exact_sum(event.damage for _, event in hits),
        "phase": ordered[-1][1].phase if ordered else UNKNOWN}
    if start is None or not ordered:
        return Progress(**totals)
    last = ordered[-1][0]
    if last < 0:
        raise InvalidInput("start_at is after the last event")
    spans = phase_spans([(at, event.phase) for at, event in ordered
                         if event.event_type == "LogPhaseChange"], last)
    begin = next((span.begin_s for span in spans
                  if span.phase == totals["phase"]), None)
    window_s = _EXACT.remainder(last, Decimal(WINDOW_S))
    window_begin = _EXACT.subtract(last, window_s)
    return Progress(
        **totals, elapsed_s=last,
        phase_s=None if begin is None else _EXACT.subtract(last, begin),
        window_s=window_s,
        window_hits=sum(at >= window_begin for at, _ in hits))
