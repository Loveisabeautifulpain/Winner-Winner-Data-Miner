"""Aggregated quality report. Counts only, no player data."""

from collections import Counter

from pipelines.normalize.contract import (
    ROLE_OF_FEATURE,
    SCHEMA_VERSION,
    TRANSFORM_VERSION,
    UNKNOWN,
)

_GROUP = ("shard", "source_type", "mode", "match_type")


class ReportBuilder:
    def __init__(self):
        self.groups = {}
        self.durations = []
        self.failures = Counter()

    def add(self, facts):
        """Add the facts of one normalized match."""
        key = tuple(facts[name] for name in _GROUP)
        group = self.groups.setdefault(key, {
            "match_count": 0,
            "airoyale_matches": 0,
            "roster_valid_matches": 0,
            "input_events": 0,
            "participants": Counter(),
            "hits": Counter(),
            "coverage": {},
        })
        group["match_count"] += 1
        group["airoyale_matches"] += facts["airoyale"]
        group["roster_valid_matches"] += facts["roster_valid"]
        group["input_events"] += facts["input_events"]
        group["participants"].update(facts["participants"])
        group["hits"].update(facts["hits"])
        for name, tally in facts["coverage"].items():
            total = group["coverage"].setdefault(name, {
                "accepted": 0, "eligible": 0, "reasons": Counter(),
                "empty": Counter()})
            total["accepted"] += tally.accepted
            total["eligible"] += tally.accepted > 0
            total["reasons"].update(tally.reasons)
            if not tally.input and tally.note:
                total["empty"][tally.note] += 1
        self.durations.append({
            "shard": facts["shard"], "match_id": facts["match_id"],
            **facts["duration"]})

    def fail(self, shard, stage, reason):
        self.failures[shard, stage, reason] += 1

    def build(self, snapshot_id):
        failed = sum(self.failures.values())
        return {
            "schema_version": SCHEMA_VERSION,
            "transform_version": TRANSFORM_VERSION,
            "snapshot_id": snapshot_id,
            "input_matches": len(self.durations) + failed,
            "normalized_matches": len(self.durations),
            "failed_matches": failed,
            "failures": [
                {"shard": shard, "stage": stage, "reason": reason, "count": count}
                for (shard, stage, reason), count in sorted(self.failures.items())
            ],
            "groups": [
                dict(zip(_GROUP, key), **_group(group))
                for key, group in sorted(self.groups.items())
            ],
            "airoyale": self._airoyale(),
            "durations": self.durations,
        }

    def _airoyale(self):
        """airoyale matches on their own, all modes and shards together."""
        hits = Counter()
        participants = Counter()
        matches = 0
        for group in self.groups.values():
            # match_type and mode are both in the key, so a group is all or none.
            if group["airoyale_matches"]:
                matches += group["match_count"]
                hits.update(group["hits"])
                participants.update(group["participants"])
        return {
            "match_count": matches,
            "participants": _participants(participants),
            "hits": _hits(hits),
        }


def _group(group):
    return {
        "match_count": group["match_count"],
        "roster_valid_matches": group["roster_valid_matches"],
        "input_events": group["input_events"],
        "participants": _participants(group["participants"]),
        "hits": _hits(group["hits"]),
        "coverage": [
            _coverage(feature, event_type, total,
                      _missing_role(group["coverage"], feature, event_type))
            for (feature, event_type), total in sorted(group["coverage"].items())
        ],
    }


def _input(total):
    return total["accepted"] + sum(total["reasons"].values())


def _missing_role(coverage, feature, event_type):
    """Events of matches in which no event of this type has the role.

    Such a match has no count for the role, so its events are only known from
    the feature "event". Gaps within a match are already in its own counts.
    """
    role = ROLE_OF_FEATURE.get(feature)
    if role is None:
        return Counter()
    missing = (_input(coverage["event", event_type])
               - _input(coverage[feature, event_type]))
    return Counter({"no_" + role: missing})


def _coverage(feature, event_type, total, missing):
    reasons = total["reasons"] + missing  # a new Counter without zero counts
    rejected = sum(reasons.values())
    count = total["accepted"] + rejected
    return {
        "feature": feature,
        "event_type": event_type,
        "eligible_matches": total["eligible"],
        "input_count": count,
        "accepted_count": total["accepted"],
        "rejected_count": rejected,
        "rate": _rate(total["accepted"], count),
        "reasons": dict(sorted(reasons.items())),
        "matches_without_input": dict(sorted(total["empty"].items())),
    }


def _participants(counts):
    return {kind: counts[kind] for kind in ("human", "bot", UNKNOWN)}


def _hits(counts):
    """Opposing hits, and what is left without the bots that are known.

    If no hit has a usable kind, the sensitivity cannot be measured. Both
    "without" values are null then, because 100 % would read as "no bots".
    """
    total = counts["total"]
    measured = counts["with_unknown_kind"] < total
    without = total - counts["with_known_bot"] if measured else None
    return {
        "total": total,
        "with_known_bot": counts["with_known_bot"],
        "with_unknown_kind": counts["with_unknown_kind"],
        "without_known_bot": without,
        "without_known_bot_rate": _rate(without, total) if measured else None,
    }


def _rate(part, whole):
    return part / whole if whole else None
