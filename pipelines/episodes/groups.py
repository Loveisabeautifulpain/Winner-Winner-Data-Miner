"""From episode rows to Gold groups, and from a group to the timeline of a match."""

from pipelines.episodes.contract import (
    AMBIGUOUS,
    CANDIDATE,
    KEYS,
    NEGATIVE,
    TABLES,
)
from pipelines.episodes.rule import DAMAGE_EVENT, exact_seconds

_GOLD = tuple(column[0] for column in TABLES["episode_statistics"])
GROUP_COLUMNS = ("schema_version", *KEYS["episode_statistics"])
UNKNOWN = "unknown"

# Events without a team or a hit, for example positions, are left out.
TIMELINE_EVENTS = frozenset({
    DAMAGE_EVENT, "LogPlayerMakeGroggy", "LogPlayerRevive", "LogPlayerKillV2",
    "LogPhaseChange", "LogMatchStart", "LogMatchEnd"})
_TIMELINE_COLUMNS = ("event_index", "event_at", "event_type", "phase",
                     "attacker_team", "victim_team", "damage", "damage_type",
                     "victim_x_m", "victim_y_m", "valid_for_combat")


def ratio(part, whole):
    return part / whole if whole else None


def with_cohort(episodes, matches):
    """Episode rows with map and mode. matches maps (shard, match_id) to its row."""
    for row in episodes:
        match = matches[row["shard"], row["match_id"]]
        yield {**row, "map": match["map"] or UNKNOWN,
               "mode": match["mode"] or UNKNOWN}


def aggregate(episodes, matches, columns=GROUP_COLUMNS):
    """Gold rows by columns, a subset of GROUP_COLUMNS with rule_version.

    Counts are recomputed from episodes, so a coarser group never averages rates
    or counts a match twice.
    """
    if "rule_version" not in columns or not set(columns) <= set(GROUP_COLUMNS):
        raise ValueError("columns must be group columns with rule_version")
    groups, seen = {}, set()
    for row in with_cohort(episodes, matches):
        key = tuple(row[name] for name in KEYS["episodes"])
        if key in seen:
            raise ValueError("episode repeats")
        seen.add(key)
        groups.setdefault(tuple(row[name] for name in columns), []).append(row)
    found = []
    for key in sorted(groups, key=lambda item: [(v is not None, str(v))
                                                for v in item]):
        rows = groups[key]
        labels = [row["label"] for row in rows]
        candidates, negatives = labels.count(CANDIDATE), labels.count(NEGATIVE)
        values = dict(
            zip(columns, key),
            match_count=len({(row["shard"], row["match_id"]) for row in rows}),
            episode_count=len(rows), candidate_count=candidates,
            negative_count=negatives, ambiguous_count=labels.count(AMBIGUOUS),
            candidate_rate=ratio(candidates, candidates + negatives),
            coverage=ratio(candidates + negatives, len(rows)))
        found.append({name: values[name] for name in _GOLD if name in values})
    return found


def select(episodes, matches, **filters):
    """Episodes of a group. filters are columns of episodes, or map and mode."""
    return [row for row in with_cohort(episodes, matches)
            if all(row[name] == value for name, value in filters.items())]


def timeline(episode, events, *, gap_s=15, context_s=15, blind=False):
    """Events around an episode, in order, with the evidence marked.

    events are the Silver events of its match. offset_s counts from the opening
    hit. role is opening, entrant, evidence, pair, outside or context. blind leaves
    out everything the rule concluded, for human labels. No player keys are shown.
    Raises ValueError if an evidence index is not in events.
    """
    begin = exact_seconds(episode["start_at"])
    end = exact_seconds(episode["last_pair_at"]) + gap_s
    pair = {episode["team_low"], episode["team_high"]}
    evidence = set(episode["evidence_indices"])
    key = episode["shard"], episode["match_id"]
    items = []
    for row in events:
        if (row["shard"], row["match_id"]) != key:
            continue
        at = exact_seconds(row["event_at"])
        if row["event_type"] not in TIMELINE_EVENTS or at is None \
                or not begin - context_s <= at <= end + context_s:
            continue
        item = {name: row[name] for name in _TIMELINE_COLUMNS}
        item["offset_s"] = float(at - begin)
        if not blind:
            item["role"] = _role(row, episode, pair, evidence, begin <= at <= end)
        items.append(((at, row["event_index"]), item))
    items.sort(key=lambda entry: entry[0])
    found = [item for _, item in items]
    if not evidence <= {item["event_index"] for item in found}:
        raise ValueError("evidence is not in the events of the match")
    header = ["shard", "match_id", "episode_id", "team_low", "team_high",
              "start_at", "last_pair_at", "phase_at_start"]
    if not blind:
        header += ["rule_version", "label", "reason", "entrant_team",
                   "evidence_indices", "distance_m"]
    return {"episode": {name: episode[name] for name in header}, "events": found}


def _role(row, episode, pair, evidence, inside):
    if row["event_index"] == episode["start_index"]:
        return "opening"
    if row["event_index"] in evidence:
        return "evidence" if row["attacker_team"] in pair else "entrant"
    if inside and row["valid_for_combat"] and row["victim_team"] in pair:
        return "pair" if row["attacker_team"] in pair else "outside"
    return "context"
