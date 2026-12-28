"""Silver v1 tables, versions and rule constants shared with later stages.

See docs/architecture/data-model.md. Every row starts with the lineage columns.
Types are string, int, long, double, bool and time (UTC RFC3339 text that keeps
the precision of the source). Team IDs are strings, as in the data model.
"""

SCHEMA_VERSION = 1
TRANSFORM_VERSION = "normalize_v1"

UNKNOWN = "unknown"
# event_type of quality rows that describe the whole match.
MATCH_LEVEL = "*"

# Same list as knownEvents in internal/pubg/parse.go.
KNOWN_EVENTS = frozenset({
    "LogMatchStart",
    "LogMatchEnd",
    "LogPlayerAttack",
    "LogPlayerTakeDamage",
    "LogPlayerMakeGroggy",
    "LogPlayerRevive",
    "LogPlayerKillV2",
    "LogPlayerPosition",
    "LogGameStatePeriodic",
    "LogPhaseChange",
})

# Roles whose coverage is always reported. Other event types report a role once
# it occurs in the match, or in the group of matches for the aggregated report.
EVENT_ROLES = {
    "LogPlayerAttack": ("attacker",),
    "LogPlayerTakeDamage": ("attacker", "victim"),
    "LogPlayerMakeGroggy": ("attacker", "victim"),
    "LogPlayerRevive": ("reviver", "victim"),
    "LogPlayerKillV2": ("killer", "victim", "finisher"),
    "LogPlayerPosition": ("character",),
}
ROLES = ("attacker", "victim", "killer", "finisher", "reviver", "character")
ROLE_FEATURES = ("team", "location", "location_in_map", "player")
# Quality feature -> role, for example "victim_team" -> "victim".
ROLE_OF_FEATURE = {
    role + "_" + name: role for role in ROLES for name in ROLE_FEATURES
}

# Never opposing combat, even if the source names an attacker.
ENVIRONMENT_DAMAGE = frozenset({
    "Damage_BlueZone",
    "Damage_Drown",
    "Damage_Explosion_BlackZone",
    "Damage_Explosion_RedZone",
    "Damage_Instant_Fall",
})

# Source codes with a known meaning, shared by damage, knock and kill. A code maps
# to itself, a skin with its own code maps to the base weapon. Based on
# damageCauserName in the public pubg/api-assets dictionaries, limited to guns and
# thrown weapons. A code that is not listed becomes "unknown".
WEAPON_CODES = {
    **{code: code for code in (
        "ProjGrenade_C",
        "ProjMolotov_C",
        "WeapACE32_C",
        "WeapAK47_C",
        "WeapAUG_C",
        "WeapAWM_C",
        "WeapBerreta686_C",
        "WeapBerylM762_C",
        "WeapBizonPP19_C",
        "WeapCrossbow_1_C",
        "WeapDP12_C",
        "WeapDP28_C",
        "WeapDesertEagle_C",
        "WeapFNFal_C",
        "WeapFamasG2_C",
        "WeapG18_C",
        "WeapG36C_C",
        "WeapGroza_C",
        "WeapHK416_C",
        "WeapK2_C",
        "WeapKar98k_C",
        "WeapL6_C",
        "WeapM16A4_C",
        "WeapM1911_C",
        "WeapM249_C",
        "WeapM24_C",
        "WeapM9_C",
        "WeapMG3_C",
        "WeapMP5K_C",
        "WeapMP9_C",
        "WeapMini14_C",
        "WeapMk12_C",
        "WeapMk14_C",
        "WeapMk47Mutant_C",
        "WeapMosinNagant_C",
        "WeapNagantM1895_C",
        "WeapOriginS12_C",
        "WeapP90_C",
        "WeapQBU88_C",
        "WeapQBZ95_C",
        "WeapRhino_C",
        "WeapSCAR-L_C",
        "WeapSKS_C",
        "WeapSaiga12_C",
        "WeapSawnoff_C",
        "WeapThompson_C",
        "WeapUMP_C",
        "WeapUZI_C",
        "WeapVSS_C",
        "WeapVector_C",
        "WeapVz61Skorpion_C",
        "WeapWin94_C",
        "WeapWinchester_C",
    )},
    "WeapDuncansHK416_C": "WeapHK416_C",
    "WeapJuliesKar98k_C": "WeapKar98k_C",
    "WeapLunchmeatsAK47_C": "WeapAK47_C",
    "WeapMadsQBU88_C": "WeapQBU88_C",
}

# Side of the square map in cm. On maps that are not listed only the origin is a
# known bound, so their locations are never reported as verified in the map.
MAP_SIZE_CM = {
    "Baltic_Main": 816000,
    "Chimera_Main": 306000,
    "Desert_Main": 816000,
    "DihorOtok_Main": 816000,
    "Erangel_Main": 816000,
    "Heaven_Main": 102000,
    "Kiki_Main": 816000,
    "Neon_Main": 816000,
    "Range_Main": 204000,
    "Savage_Main": 408000,
    "Summerland_Main": 204000,
    "Tiger_Main": 816000,
}

# Part of the snapshot ID. Change a version when its rule changes.
CONFIG = {
    "bot_rule": "no_verified_signal_v2",
    "damage_rule": "environment_and_self_v2",
    "map_bounds": "square_cm_v2",
    "phase_rule": "log_phase_change_not_after_v1",
    "player_key": "sha256_shard_account_v1",
    "report_role_denominator": "all_events_in_group_v2",
    "team_rule": "valid_roster_and_participant_v3",
    "weapon_id": "weapon_codes_v1",
    "zone_source": "gameState.safetyZone",
}

_LINEAGE = (
    ("schema_version", "int", False),
    ("snapshot_id", "string", False),
    ("source_type", "string", False),
    ("tournament_id", "string", True),
    ("shard", "string", False),
    ("match_id", "string", False),
)
_EVENT = _LINEAGE + (("event_index", "long", False),)
_COMBAT = (
    ("attacker_team", "string", True),
    ("victim_team", "string", True),
    ("attacker_key", "string", True),
    ("victim_key", "string", True),
    ("damage", "double", True),
    ("damage_type", "string", True),
    ("weapon_id", "string", True),
    ("attacker_x_m", "double", True),
    ("attacker_y_m", "double", True),
    ("victim_x_m", "double", True),
    ("victim_y_m", "double", True),
)

# table -> ((column, type, nullable), ...)
SCHEMAS = {
    "matches": _LINEAGE + (
        ("created_at", "time", True),
        ("start_at", "time", True),
        ("end_at", "time", True),
        ("map", "string", True),
        ("mode", "string", True),
        ("duration_s", "double", True),
        ("duration_source", "string", True),
        ("roster_valid", "bool", False),
    ),
    "participants": _LINEAGE + (
        ("participant_id", "string", False),
        ("player_key", "string", True),
        ("team_id", "string", True),
        ("kind", "string", False),
        ("survival_s", "double", True),
    ),
    "teams": _LINEAGE + (
        ("team_id", "string", False),
        ("rank", "int", True),
        ("organization_key", "string", True),
    ),
    "events": _EVENT + (
        ("event_type", "string", False),
        ("raw_time", "string", True),
        ("event_at", "time", True),
        ("phase", "string", False),
        ("valid_for_combat", "bool", False),
    ) + _COMBAT,
    "damage_events": _EVENT + _COMBAT,
    "kill_events": _EVENT + (
        ("killer_key", "string", True),
        ("victim_key", "string", True),
        ("weapon_id", "string", True),
        ("finisher_key", "string", True),
        ("killer_x_m", "double", True),
        ("killer_y_m", "double", True),
        ("victim_x_m", "double", True),
        ("victim_y_m", "double", True),
    ),
    "knock_events": _EVENT + (
        ("attacker_key", "string", True),
        ("victim_key", "string", True),
        ("weapon_id", "string", True),
    ),
    "revive_events": _EVENT + (
        ("reviver_key", "string", True),
        ("victim_key", "string", True),
    ),
    "positions": _EVENT + (
        ("player_key", "string", True),
        ("x_m", "double", True),
        ("y_m", "double", True),
        ("z_m", "double", True),
    ),
    "zones": _EVENT + (
        ("phase", "string", False),
        ("center_x_m", "double", True),
        ("center_y_m", "double", True),
        ("radius_m", "double", True),
    ),
    "rejects": _LINEAGE + (
        ("event_index", "long", True),
        ("stage", "string", False),
        ("reason", "string", False),
        ("raw_path", "string", False),
    ),
    "quality": _LINEAGE + (
        ("feature", "string", False),
        ("event_type", "string", False),
        ("eligible", "bool", False),
        ("reason", "string", True),
        ("input_count", "long", False),
        ("accepted_count", "long", False),
        ("rejected_count", "long", False),
    ),
}

_M = ("shard", "match_id")
_E = _M + ("event_index",)
PRIMARY_KEYS = {
    "matches": _M,
    "participants": _M + ("participant_id",),
    "teams": _M + ("team_id",),
    "events": _E,
    "damage_events": _E,
    "kill_events": _E,
    "knock_events": _E,
    "revive_events": _E,
    "positions": _E,
    "zones": _E,
    "rejects": _E + ("stage", "reason"),
    "quality": _M + ("feature", "event_type"),
}

_COLUMNS = {
    table: tuple(column[0] for column in columns)
    for table, columns in SCHEMAS.items()
}


class PairError(Exception):
    """One match cannot be normalized. Holds codes, never source content."""

    def __init__(self, stage, reason):
        super().__init__(stage + ": " + reason)
        self.stage = stage
        self.reason = reason


def source_type(shard):
    """Source of a shard. Never derived from the game mode."""
    return shard if shard in ("steam", "tournament") else UNKNOWN


def lineage(shard, match_id, snapshot_id):
    return {
        "schema_version": SCHEMA_VERSION,
        "snapshot_id": snapshot_id,
        "source_type": source_type(shard),
        "tournament_id": None,
        "shard": shard,
        "match_id": match_id,
    }


def make_row(table, base, **values):
    """Build a row in column order. Columns that are not given are null."""
    columns = _COLUMNS[table]
    extra = values.keys() - set(columns)
    if extra:
        raise ValueError(f"{table} has no column {sorted(extra)}")
    return {
        name: values[name] if name in values else base.get(name)
        for name in columns
    }
