"""third_party_v0.1 and the time baseline for one match. No file access.

Reference: docs/domain/semantic-events.md. Times and distances are compared
exactly, so a value on a threshold never depends on float rounding.
"""

import hashlib
import math
from bisect import bisect_left, bisect_right
from collections import Counter
from dataclasses import dataclass
from fractions import Fraction

from pipelines.episodes.contract import (
    AMBIGUOUS,
    CANDIDATE,
    DISTANT_ONLY,
    EARLY_OR_TIED,
    MISSING_LOCATION,
    MODES,
    NEAR_ENTRY,
    NEGATIVE,
    NO_ENTRY,
    TABLES,
    TIME_ENTRY,
    TRUNCATED,
    RuleConfig,
)
from pipelines.normalize.contract import ENVIRONMENT_DAMAGE
from pipelines.normalize.values import dump_json, parse_instant

DAMAGE_EVENT = "LogPlayerTakeDamage"
_COLUMNS = tuple(column[0] for column in TABLES["episodes"])
_LINEAGE = ("schema_version", "snapshot_id", "source_type", "tournament_id",
            "shard", "match_id")


@dataclass(frozen=True)
class _Hit:
    index: int
    at: Fraction
    text: str
    phase: str
    attacker: str
    victim: str
    x: float
    y: float

    @property
    def order(self):
        return self.at, self.index


def exact_seconds(text):
    """Exact seconds since the epoch of a Silver time, None if it has none."""
    at = parse_instant(text)
    if at is None:
        return None
    return at.seconds + Fraction(int(at.digits or "0"), 10 ** len(at.digits))


def episode_id(shard, match_id, team_low, team_high, start_index):
    """Stable ID. It has no rule version, both rules judge the same episode."""
    text = dump_json([shard, match_id, team_low, team_high, start_index])
    return "e1-" + hashlib.sha256(text.encode()).hexdigest()[:32]


def match_exclusion(match):
    """Reason why a match is outside the scope of the rule, else None."""
    if match["mode"] not in MODES:
        return "mode_not_squad"
    if not match["roster_valid"]:
        return "roster_invalid"
    return None


def detect_match(match, events, config=RuleConfig()):
    """Return (episode rows, counts) of one match.

    match is a row of Silver matches and events all Silver events of that match in
    any order: events that are no damage show how far the data reaches. Each
    episode has one row per rule version. In counts, damage_rows equals
    combat_hits plus every "damage_excluded:{reason}".
    """
    counts = Counter(matches=1)
    excluded = match_exclusion(match)
    counts["match_excluded:" + excluded if excluded else "matches_eligible"] += 1
    key = match["shard"], match["match_id"]
    hits, indices, last = [], set(), None
    for row in events:
        if (row["shard"], row["match_id"]) != key:
            raise ValueError("event of another match")
        if row["event_index"] in indices:
            raise ValueError("event_index repeats")
        indices.add(row["event_index"])
        at = exact_seconds(row["event_at"])
        if at is not None and (last is None or at > last):
            last = at
        if row["event_type"] != DAMAGE_EVENT:
            continue
        counts["damage_rows"] += 1
        problem = "match_excluded" if excluded else _problem(row, at)
        if problem is not None:
            counts["damage_excluded:" + problem] += 1
            continue
        counts["combat_hits"] += 1
        hits.append(_Hit(row["event_index"], at, row["event_at"], row["phase"],
                         row["attacker_team"], row["victim_team"],
                         row["victim_x_m"], row["victim_y_m"]))
    hits.sort(key=lambda hit: hit.order)

    pairs, incoming = {}, {}
    for hit in hits:
        pair = tuple(sorted((hit.attacker, hit.victim), key=_team_order))
        pairs.setdefault(pair, []).append(hit)
        incoming.setdefault(hit.victim, []).append(hit)
    times = {team: [hit.at for hit in group] for team, group in incoming.items()}

    found = []
    for pair, group in pairs.items():
        for episode in _split(group, config.gap_s):
            begin, end = episode[0].at, episode[-1].at + config.gap_s
            outside = []
            for team in pair:
                group_times = times.get(team, [])
                for hit in incoming.get(team, [])[
                        bisect_left(group_times, begin):
                        bisect_right(group_times, end)]:
                    if hit.attacker not in pair:
                        outside.append(hit)
            outside.sort(key=lambda hit: hit.order)
            truncated = match["end_at"] is None and last < end
            found.append((episode, pair, outside, truncated))
    found.sort(key=lambda item: item[0][0].order)

    rows = []
    third_party, baseline = config.versions
    for episode, pair, outside, truncated in found:
        for version, limit in ((third_party, config.distance_m), (baseline, None)):
            rows.append(_row(match, episode, pair, version,
                             _classify(episode, outside, truncated, limit)))
    return rows, counts


def _problem(row, at):
    """Why a damage row is no hit between two known teams, None if it is one."""
    if row["damage"] is None:
        return "invalid_damage"
    if row["damage"] <= 0:
        return "zero_damage"
    if row["damage_type"] in ENVIRONMENT_DAMAGE:
        return "environment"
    if row["attacker_key"] is not None and row["attacker_key"] == row["victim_key"]:
        return "self_damage"
    if row["attacker_team"] is None or row["victim_team"] is None:
        return "team_unknown"
    if row["attacker_team"] == row["victim_team"]:
        return "same_team"
    if not row["valid_for_combat"]:
        return "not_valid_for_combat"
    return "missing_time" if at is None else None


def _team_order(team):
    return (0, int(team), team) if team.isdecimal() else (1, 0, team)


def _split(hits, gap):
    """Episodes of one pair. A gap of exactly gap seconds does not split."""
    episodes = []
    for hit in hits:
        if episodes and hit.at - episodes[-1][-1].at <= gap:
            episodes[-1].append(hit)
        else:
            episodes.append([hit])
    return episodes


def _classify(episode, outside, truncated, limit):
    """(label, reason, entrant team, evidence, distance) of one episode.

    limit is the largest distance in metres, None for the baseline.
    """
    first = episode[0]
    reply = next((hit for hit in episode if hit.attacker != first.attacker), None)
    orders = [hit.order for hit in episode]

    def result(label, reason, hit=None, distance=None):
        # Only pair hits before the outside hit can be the nearest one.
        place = 0 if hit is None else bisect_left(orders, hit.order)
        nearest = episode[place - 1] if place else None
        evidence = [item.index for item in (first, reply, nearest, hit)
                    if item is not None]
        return (label, reason, None if hit is None else hit.attacker,
                list(dict.fromkeys(evidence)), distance)

    unclear = distant = None
    for hit in outside:
        if reply is None or reply.at >= hit.at:
            unclear = unclear or result(AMBIGUOUS, EARLY_OR_TIED, hit)
            continue
        offset = _offset(episode[bisect_left(orders, hit.order) - 1], hit)
        distance = None if offset is None else math.hypot(*map(float, offset))
        if limit is None:
            return result(CANDIDATE, TIME_ENTRY, hit, distance)
        if offset is None:
            unclear = unclear or result(AMBIGUOUS, MISSING_LOCATION, hit)
        elif offset[0] ** 2 + offset[1] ** 2 <= limit ** 2:
            return result(CANDIDATE, NEAR_ENTRY, hit, distance)
        else:
            distant = distant or result(NEGATIVE, DISTANT_ONLY, hit, distance)
    if truncated:  # no candidate so far, and the missing part could hold one
        return result(AMBIGUOUS, TRUNCATED)
    return unclear or distant or result(NEGATIVE, NO_ENTRY)


def _offset(left, right):
    """Exact (dx, dy) between two victims, None if a coordinate is missing."""
    if None in (left.x, left.y, right.x, right.y):
        return None
    return tuple(Fraction(repr(a)) - Fraction(repr(b))
                 for a, b in ((left.x, right.x), (left.y, right.y)))


def _row(match, episode, pair, version, outcome):
    first = episode[0]
    label, reason, entrant, evidence, distance = outcome
    values = {name: match[name] for name in _LINEAGE}
    values.update(
        episode_id=episode_id(match["shard"], match["match_id"], *pair, first.index),
        team_low=pair[0], team_high=pair[1], start_index=first.index,
        rule_version=version, start_at=first.text, last_pair_at=episode[-1].text,
        phase_at_start=first.phase, label=label, reason=reason,
        entrant_team=entrant, evidence_indices=evidence, distance_m=distance)
    return {name: values[name] for name in _COLUMNS}
