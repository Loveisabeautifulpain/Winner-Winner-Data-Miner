"""Tables, versions, bins and errors of the Spark batch.

Silver columns come from pipelines.normalize.SCHEMAS. Type names are the same
here, plus decimal, which is DECIMAL(38,9) so that sums do not depend on order.
"""

from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from pipelines.normalize import SCHEMAS

BATCH_VERSION = "spark_batch_v1"
UNKNOWN = "unknown"
TOTAL = "*"  # total over a dimension, never the same as unknown

CODECS = ("snappy", "zstd")
# Layout -> length of the created_at prefix that names a date partition.
LAYOUTS = {"month": 7, "day": 10}
PARTITION_COLUMNS = ("part_shard", "part_date")

# Lower edges of [a,b) bins. The last bin has no upper edge.
DISTANCE_EDGES_M = (0, 10, 25, 50, 100, 200, 300, 500)
DAMAGE_EDGES = (0, 10, 20, 30, 40, 50, 75, 100)
SURVIVAL_EDGES_S = (0, 60, 300, 600, 900, 1200, 1500, 1800)
CELL_M = 100

# Part of the batch ID. Change a version when its rule changes.
CONFIG = {
    "bins": "bins_v1",
    "distance_edges_m": list(DISTANCE_EDGES_M),
    "damage_edges": list(DAMAGE_EDGES),
    "survival_edges_s": list(SURVIVAL_EDGES_S),
    "cell_m": CELL_M,
    "hit_rule": "valid_for_combat_v1",
    "kill_rule": "linked_opposing_teams_v1",
    "observed_time": "start_to_end_by_phase_exact_bounds_v2",
    "weapon_share": "known_weapon_by_distance_bin_v2",
    "sum": "decimal_scale_9_half_up_v1",
}

# metric -> (Silver rows it must add up to, whether value is the damage sum of
# valid hits). gold._check_values covers the metrics with any other sum.
METRICS = {
    "matches": ("matches", False),
    "player_matches": ("participants", False),
    "team_matches": ("teams", False),
    "survival": ("participants", False),
    "combat_hits": ("damage_events", False),
    "combat_kills": ("deaths", False),
    "combat_density": ("hits", False),
    "weapon_hits": ("hits", True),
    "damage_histogram": ("hits", True),
    "damage_by_distance": ("hits", True),
    "hits_by_kind": ("hits", True),
    "player_damage": ("hits", True),
    "team_damage": ("hits", True),
    "weapon_kills": ("kills", False),
    "player_kills": ("kills", False),
    "team_kills": ("kills", False),
    "kill_location": ("kills", False),
    "player_deaths": ("deaths", False),
    "death_location": ("deaths", False),
}
# Metrics that need the episode rule of TASK-013.
UNAVAILABLE_METRICS = ("first_hit_distance", "third_party")
RULE_NOT_RUN = "rule_not_run"

_SOURCE = (
    ("schema_version", "int", False),
    ("snapshot_id", "string", False),
    ("source_type", "string", False),
    ("tournament_id", "string", True),
    ("shard", "string", False),
)
_COHORT = (
    ("map", "string", False),
    ("mode", "string", False),
    ("phase", "string", False),
)
_COUNTS = (
    ("match_count", "long", False),
    ("eligible_count", "long", False),
    ("missing_count", "long", False),
)
_TEAM = (
    ("match_id", "string", False),
    ("team_id", "string", False),
    ("kills", "long", True),
    ("damage", "double", True),
    ("rank", "int", True),
)

GOLD_SCHEMAS = {
    "contributions": _SOURCE + (("match_id", "string", False),) + _COHORT + (
        ("roster_valid", "bool", False),
        ("metric", "string", False),
        ("dimension", "string", False),
        ("subdimension", "string", False),
        ("n", "long", True),
        ("value", "decimal", True),
        ("status", "string", False),
        ("reason", "string", True),
    ),
    "player_statistics": _SOURCE + _COHORT + (
        ("player_key", "string", False),
        ("kills", "long", True),
        ("deaths", "long", False),
        ("damage", "double", True),
    ) + _COUNTS,
    "team_statistics": _SOURCE + _COHORT + _TEAM + _COUNTS,
    "weapon_statistics": _SOURCE + _COHORT + (
        ("weapon_id", "string", False),
        ("distance_bin", "string", False),
        ("hits", "long", False),
        ("kills", "long", False),
        ("damage", "double", False),
        ("known_hits", "long", False),
        ("known_kills", "long", False),
        ("hit_share", "double", True),
        ("kill_share", "double", True),
    ) + _COUNTS,
    "combat_statistics": _SOURCE + _COHORT + (
        ("hits", "long", True),
        ("kills", "long", True),
        ("damage", "double", True),
        ("damage_per_hit", "double", True),
        ("observed_hits", "long", False),
        ("observed_s", "double", True),
        ("hits_per_minute", "double", True),
        ("roster_valid_matches", "long", False),
        ("rule_version", "string", True),
        ("episode_count", "long", True),
        ("candidate_count", "long", True),
        ("negative_count", "long", True),
        ("ambiguous_count", "long", True),
        ("candidate_rate", "double", True),
        ("coverage", "double", True),
        ("episode_status", "string", False),
        ("episode_reason", "string", True),
    ) + _COUNTS,
    "tournament_statistics": _SOURCE + _COHORT + _TEAM + _COUNTS,
}

_GROUP_KEY = ("snapshot_id", "source_type", "tournament_id", "shard",
              "map", "mode", "phase")
GOLD_KEYS = {
    "contributions": ("shard", "match_id", "phase", "metric", "dimension",
                      "subdimension"),
    "player_statistics": _GROUP_KEY + ("player_key",),
    "team_statistics": _GROUP_KEY + ("match_id", "team_id"),
    "weapon_statistics": _GROUP_KEY + ("weapon_id", "distance_bin"),
    "combat_statistics": _GROUP_KEY + ("rule_version",),
    "tournament_statistics": _GROUP_KEY + ("match_id", "team_id"),
}

_TYPES = {
    "string": StringType(),
    "time": StringType(),  # exact source precision, see order_sql
    "int": IntegerType(),
    "long": LongType(),
    "double": DoubleType(),
    "bool": BooleanType(),
    "decimal": DecimalType(38, 9),
}


class BatchError(Exception):
    """The batch was not published. Holds codes and counts, never payload."""


def layer_of(table):
    if table in SCHEMAS:
        return "silver"
    if table in GOLD_SCHEMAS:
        return "gold"
    raise ValueError("unknown table " + str(table))


def columns_of(table):
    return SCHEMAS[table] if layer_of(table) == "silver" else GOLD_SCHEMAS[table]


def struct_of(table, partitioned=False):
    fields = [StructField(name, _TYPES[kind], nullable)
              for name, kind, nullable in columns_of(table)]
    if partitioned:
        fields += [StructField(name, StringType(), False)
                   for name in PARTITION_COLUMNS]
    return StructType(fields)


def fraction_sql(column):
    """Fraction digits of a Silver time, padded so that text order is exact."""
    return f"rpad(regexp_extract({column}, '[.]([0-9]+)Z', 1), 30, '0')"


def order_sql(column="event_at", index="event_index"):
    """Sort expressions equal to the reference order (event_at, event_index)."""
    return [f"substring({column}, 1, 19)", fraction_sql(column), index]


def instant_sql(column):
    """Text key of a Silver time that compares exactly, with every digit."""
    return f"concat(substring({column}, 1, 19), '.', {fraction_sql(column)})"


def micros_sql(column):
    """Microseconds since the epoch. Further digits are cut off.

    For durations only. Compare instants with instant_sql or order_sql.
    """
    return (f"unix_micros(CAST(concat(substring({column}, 1, 19), '.', "
            f"substring({fraction_sql(column)}, 1, 6), 'Z') AS TIMESTAMP))")


def bin_sql(column, edges):
    """Label of the [a,b) bin of a column, or unknown if it is null."""
    cases = [f"WHEN {column} < {high} THEN '[{low},{high})'"
             for low, high in zip(edges, edges[1:])]
    return (f"CASE WHEN {column} IS NULL THEN '{UNKNOWN}' " + " ".join(cases)
            + f" ELSE '[{edges[-1]},inf)' END")
