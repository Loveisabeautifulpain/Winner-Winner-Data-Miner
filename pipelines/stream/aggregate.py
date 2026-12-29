"""Pure calculation of one session from its distinct events."""

import hashlib
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Context, Decimal

from pipelines.normalize import normalize_match
from pipelines.normalize.values import dump_json
from pipelines.stream.contract import CONTROLS, NO_REVIVAL, UNKNOWN, WINDOW_S
from pipelines.stream.metadata import placeholder

_CONTEXT = Context(prec=400)  # holds the sum of any finite doubles
_SCALE = Decimal("1e-9")  # same scale as damage in pipelines/spark


@dataclass(frozen=True)
class Fact:
    """What the metrics need of an event. detail is JSON-compatible."""

    seconds: int
    digits: str
    text: str
    event_type: str
    detail: dict


@dataclass(frozen=True)
class Summary:
    contributions: dict  # (window, phase, metric, dimension) -> (n, value)
    count: int
    event_id_sha256: str
    has_end: bool
    anchor: str  # event time where window 0 starts, None without events
    anchor_source: str
    last_event_time: str
    alive: int  # None if unknown
    alive_teams: int
    alive_reason: str


def facts_of(events, metadata, shard, match_id):
    """Details of new events, by event index. events has (index, element).

    Uses the rules of the batch path. They look at one event and the roster, so
    the result does not depend on how events are spread over micro-batches. Only
    the phase needs the other events and is left to summarize.
    """
    document = metadata.document or placeholder(match_id)
    indices = [index for index, _ in events]
    array = b"[" + b",".join(element for _, element in events) + b"]"
    tables = normalize_match(document, array, shard=shard, match_id=match_id,
                             snapshot_id="").tables
    details = {index: {} for index in indices}
    for row in tables["events"]:
        detail = details[indices[row["event_index"]]]
        if row["event_type"] == "LogPhaseChange":
            detail["phase"] = row["phase"]
        if row["valid_for_combat"]:
            damage = Decimal(repr(row["damage"])).quantize(
                _SCALE, rounding=ROUND_HALF_UP, context=_CONTEXT)
            detail["hit"] = [row["attacker_team"], format(damage, "f")]
    teams = {key: team for key, team in metadata.players if key is not None}
    for row in tables["kill_events"]:
        killer, victim = row["killer_key"], row["victim_key"]
        teams_known = metadata.roster_valid and killer in teams and victim in teams
        credited = teams_known and teams[killer] != teams[victim]
        details[indices[row["event_index"]]]["kill"] = [
            teams[killer] if credited else None, victim]
    return details


def summarize(facts, metadata, shard, match_id, revival_rule=NO_REVIVAL):
    """Summary of facts, a dict of event index to Fact."""
    ordered = sorted(facts.items(), key=lambda item: (
        item[1].seconds, item[1].digits, item[0]))
    starts = [fact for _, fact in ordered if fact.event_type == "LogMatchStart"]
    anchor = starts[0] if starts else ordered[0][1] if ordered else None
    totals = {}

    def add(window, phase, metric, dimension, value=None):
        n, before = totals.get((window, phase, metric, dimension), (0, None))
        if value is not None:
            value = _CONTEXT.add(before or Decimal(0), Decimal(value))
        totals[window, phase, metric, dimension] = n + 1, value

    digest = hashlib.sha256()
    phase = UNKNOWN
    victims = []
    for index, fact in ordered:
        digest.update(dump_json([shard, match_id, index]).encode() + b"\n")
        phase = fact.detail.get("phase", phase)
        window = _window(fact, anchor)
        add(window, phase, "events", fact.event_type)
        if "hit" in fact.detail:
            team, damage = fact.detail["hit"]
            add(window, phase, "hits", team, damage)
        if "kill" in fact.detail:
            team, victim = fact.detail["kill"]
            victims.append(victim)
            if team is not None:
                add(window, phase, "kills", team)
    alive, alive_teams, reason = _alive(metadata, victims, revival_rule)
    return Summary(
        contributions={key: (n, None if value is None else format(value, "f"))
                       for key, (n, value) in totals.items()},
        count=len(facts),
        event_id_sha256=digest.hexdigest(),
        has_end=any(f.event_type == "LogMatchEnd" for f in facts.values()),
        anchor=anchor and anchor.text,
        anchor_source=anchor and ("match_start" if starts else "first_event"),
        last_event_time=ordered[-1][1].text if ordered else None,
        alive=alive, alive_teams=alive_teams, alive_reason=reason)


def _window(fact, anchor):
    """Index of [anchor + 60 i, anchor + 60 (i + 1)), exact for any fraction."""
    seconds = fact.seconds - anchor.seconds
    if fact.digits < anchor.digits:  # digits compare like fractions
        seconds -= 1
    return seconds // WINDOW_S


def _alive(metadata, victims, revival_rule):
    if not metadata.roster_valid:
        reason = metadata.reason or "roster_invalid"
    elif revival_rule is None:
        reason = "revival_rule_unknown"
    elif any(key is None for key, _ in metadata.players):
        reason = "unlinked_participant"
    elif None in victims:
        reason = "unlinked_victim"
    elif len(set(victims)) != len(victims):
        reason = "died_twice"  # so the player came back
    else:
        teams = [team for key, team in metadata.players if key not in set(victims)]
        return len(teams), len(set(teams)), None
    return None, None, reason


def difference(summary, controls):
    """Why the events do not reconcile with the controls yet, or None."""
    for name in CONTROLS:
        if name not in controls:
            return "missing_" + name
    for control in controls.values():
        if not control["expected_count"] == control["sent_count"] == summary.count:
            return "count_mismatch"
        if control["event_id_sha256"] != summary.event_id_sha256:
            return "digest_mismatch"
        if control["truncated"] == summary.has_end:
            return "truncated_mismatch"
    if len({control["rejected_count"] for control in controls.values()}) != 1:
        return "count_mismatch"
    return None
