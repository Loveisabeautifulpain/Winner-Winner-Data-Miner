"""Bronze to Silver reference pipeline (TASK-006). Standard library only.

Stable API:

normalize_match(match_bytes, telemetry_bytes, *, shard, match_id, snapshot_id)
    Pure. Returns MatchResult with tables, a dict of table name to list of row
    dicts for every table in SCHEMAS. Raises PairError(stage, reason) if a
    document has no usable structure.

normalize_snapshot(data_root, output_root, keys=None, *, run_id=None)
    Verifies pairs against their Bronze manifests and publishes
    output_root/{snapshot_id}/ with silver/{table}.jsonl, quality_report.json
    and manifest.json. Returns SnapshotResult with snapshot_id, path, manifest,
    report and reused. A bad pair only fails its own match.

read_table(snapshot_path, table)
    Yields the rows of a published table.

load_pair(data_root, shard, match_id)
    Returns the verified bytes of a pair or raises PairError.

SCHEMAS, PRIMARY_KEYS
    Column order, types, nullability and keys of the Silver tables.

WEAPON_CODES
    Source weapon code to weapon_id. Its version is CONFIG["weapon_id"].

Semantics to rely on:

- event_index is the zero-based index in the raw array. Event tables are
  ordered by (event_at, event_index) within a match, and matches by
  (shard, match_id).
- Every raw index is in events or in rejects, never in both. rejects with a
  null event_index describe the match. The quality rows with feature "event"
  hold input = accepted + rejected per event type.
- Unknown event types are accepted. The feature "known_type" counts them.
- Teams are strings. A team is null if it is missing, not positive, or not in a
  valid roster. Without a valid roster every event team is null, the event stays,
  valid_for_combat is false and the quality reason is roster_invalid.
- A team is also null if the roster puts the linked participant in another team.
  The feature "{role}_team" then has the reason team_conflict, and "combat" has
  attacker_team_conflict or victim_team_conflict.
- Damage with the same account on both sides keeps its rows and event_index, but
  valid_for_combat is false with the combat reason self_damage. This is checked
  before the roster and the teams, so same_team means another team member.
- kind is "unknown" for everyone until a bot signal is verified. ID prefixes are
  not used. The report then has null for without_known_bot and its rate.
- weapon_id is null if the source has no code, "unknown" if the code is not in
  WEAPON_CODES, else the mapped code. The feature "weapon" counts all three.
- x and y are null if they are not finite, negative or beyond a known map. The
  feature "{role}_location" counts usable locations, "{role}_location_in_map"
  only those checked against known map bounds, otherwise map_bounds_unknown.
  Zone centres follow the same rule with "zone" and "zone_location_in_map".
  A periodic state that is rejected counts in both as event_rejected.
- An event type without declared roles gets "{role}_*" quality rows only in
  matches where the role occurs. The groups of quality_report.json use all events
  of that type in the group as input_count and count the rest as no_{role}. Take
  rates over several matches from there, not from a sum of quality rows.
- Symlinks below data_root are never followed, not even to list matches.
- A rerun compares with an existing snapshot only if it is a plain directory of
  regular files. Otherwise it raises SnapshotError before it opens any of them.
- Distances are in metres, times in UTC.
"""

from pipelines.normalize.bronze import Pair, load_pair
from pipelines.normalize.contract import (
    CONFIG,
    PRIMARY_KEYS,
    SCHEMA_VERSION,
    SCHEMAS,
    TRANSFORM_VERSION,
    WEAPON_CODES,
    PairError,
)
from pipelines.normalize.snapshot import (
    SnapshotError,
    SnapshotResult,
    normalize_snapshot,
    read_table,
)
from pipelines.normalize.transform import MatchResult, normalize_match, player_key

__all__ = [
    "CONFIG",
    "MatchResult",
    "PRIMARY_KEYS",
    "Pair",
    "PairError",
    "SCHEMAS",
    "SCHEMA_VERSION",
    "SnapshotError",
    "SnapshotResult",
    "TRANSFORM_VERSION",
    "WEAPON_CODES",
    "load_pair",
    "normalize_match",
    "normalize_snapshot",
    "player_key",
    "read_table",
]
