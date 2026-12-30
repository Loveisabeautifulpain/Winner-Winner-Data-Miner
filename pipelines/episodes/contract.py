"""Versions, labels, thresholds and tables of the third-party detector."""

from dataclasses import dataclass

# Part of every run and batch ID. v2: TRUNCATED goes before the other ambiguous reasons.
DETECTOR_VERSION = "episodes_v2"
MODES = ("squad", "squad-fpp")

THIRD_PARTY = "third_party_v0.1"
TIME_BASELINE = "time_baseline_v0.1"
# Only these versions may be measured on the holdout.
LOCKED_VERSIONS = (THIRD_PARTY, TIME_BASELINE)

CANDIDATE, NEGATIVE, AMBIGUOUS = "candidate", "negative", "ambiguous"
LABELS = (CANDIDATE, NEGATIVE, AMBIGUOUS)

NEAR_ENTRY = "NEAR_ENTRY"
TIME_ENTRY = "TIME_ENTRY"  # candidate of the baseline, which has no distance step
NO_ENTRY = "NO_ENTRY"
DISTANT_ONLY = "DISTANT_ONLY"
EARLY_OR_TIED = "EARLY_OR_TIED"
MISSING_LOCATION = "MISSING_LOCATION"
TRUNCATED = "TRUNCATED"


class EpisodeError(Exception):
    """Nothing was published or read. Holds codes and counts, never payload."""


@dataclass(frozen=True)
class RuleConfig:
    """Thresholds. Values other than the defaults are for the dev set only."""

    gap_s: int = 15
    distance_m: int = 100

    def __post_init__(self):
        for value in (self.gap_s, self.distance_m):
            if type(value) is not int or value < 1:
                raise ValueError("thresholds must be positive integers")

    @property
    def versions(self):
        """(third party, time baseline). Other thresholds never share a version."""
        gap = "" if self.gap_s == 15 else f"-gap{self.gap_s}"
        distance = "" if self.distance_m == 100 else f"-dist{self.distance_m}"
        return THIRD_PARTY + gap + distance, TIME_BASELINE + gap

    def describe(self):
        return {"gap_s": self.gap_s, "distance_m": self.distance_m,
                "modes": list(MODES), "rule_versions": list(self.versions)}


_SOURCE = (
    ("schema_version", "int", False),
    ("snapshot_id", "string", False),
    ("source_type", "string", False),
    ("tournament_id", "string", True),
    ("shard", "string", False),
)

# table -> ((column, type, nullable), ...), types as in pipelines.normalize plus
# longs, an array of long.
TABLES = {
    "episodes": _SOURCE + (
        ("match_id", "string", False),
        ("episode_id", "string", False),
        ("team_low", "string", False),
        ("team_high", "string", False),
        ("start_index", "long", False),
        ("rule_version", "string", False),
        ("start_at", "time", False),
        ("last_pair_at", "time", False),
        ("phase_at_start", "string", False),
        ("label", "string", False),
        ("reason", "string", False),
        ("entrant_team", "string", True),
        ("evidence_indices", "longs", False),
        ("distance_m", "double", True),
    ),
    "episode_statistics": _SOURCE + (
        ("map", "string", False),
        ("mode", "string", False),
        ("phase_at_start", "string", False),
        ("rule_version", "string", False),
        ("match_count", "long", False),
        ("episode_count", "long", False),
        ("candidate_count", "long", False),
        ("negative_count", "long", False),
        ("ambiguous_count", "long", False),
        ("candidate_rate", "double", True),
        ("coverage", "double", True),
    ),
}
KEYS = {
    "episodes": ("episode_id", "rule_version"),
    "episode_statistics": ("snapshot_id", "source_type", "tournament_id", "shard",
                           "map", "mode", "phase_at_start", "rule_version"),
}

# Silver columns that the rule reads.
MATCH_COLUMNS = ("schema_version", "snapshot_id", "source_type", "tournament_id",
                 "shard", "match_id", "map", "mode", "end_at", "roster_valid")
EVENT_COLUMNS = ("shard", "match_id", "event_index", "event_type", "event_at",
                 "phase", "valid_for_combat", "attacker_team", "victim_team",
                 "attacker_key", "victim_key", "damage", "damage_type",
                 "victim_x_m", "victim_y_m")
