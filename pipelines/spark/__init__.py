"""Bronze to Silver and Gold Parquet with PySpark (TASK-007).

Stable API:

run_batch(spark, data_root, reference_path, output_root, *, partitions=2,
          cut_partitions=None, codec="snappy", layout="month")
    data_root has bronze/. reference_path is the path of a snapshot published by
    pipelines.normalize.normalize_snapshot from the same Bronze. Publishes
    output_root/{batch_id}/ with silver/{table}/, gold/{table}/ and
    manifest.json. Returns BatchResult(batch_id, path, manifest, reused).
    Raises ValueError for bad arguments and BatchError or OSError if nothing was
    published. Staging is removed in every case.

read_batch_table(spark, batch_path, table)
    DataFrame of any table in pipelines.normalize.SCHEMAS or GOLD_SCHEMAS.

compare_silver(spark, batch_path, reference_path)
    {"equal", "order_mismatches", "tables": {table: {"expected", "actual",
    "missing", "extra", "changed", "duplicates"}}} by primary key, all columns.

compare_storage(spark, batch_path, work_root, *, codecs, layouts, repeats=3, ...)
    Bytes, files and two scans of the Silver events per codec and layout.

verify_batch(batch_path)
    Checks every file against the manifest and returns the manifest. Raises
    BatchError for a changed, missing or additional file of any name. Only
    manifest.json, _SUCCESS and the .crc of an existing file may be unlisted.
    run_batch does the same before it reuses a batch.

Semantics to rely on:

- partitions and cut_partitions change files, never rows, digests or batch_id.
  codec and layout are part of batch_id. manifest["tables"][t] has rows, digest,
  files and bytes. The digest ignores row order.
- snapshot_id is the one of the reference. A match that failed there has only
  its rejects and quality rows, and is in no Gold count.
- event_at is text with the source precision. Sort with order_sql().
- "*" in map, mode, phase or distance_bin is the total over it, "unknown" is a
  value that is missing. Never add "*" rows to others. A source map or mode that
  is itself "*" raises BatchError "Silver check failed" with the problem
  map_equals_total_symbol or mode_equals_total_symbol, and nothing is published.
- Hits are events with valid_for_combat. Kills need a killer and a victim that
  are linked to participants of two different teams in a valid roster. Deaths are
  all kill events, also without a killer.
- contributions has a row per match, phase, metric, dimension and subdimension.
  n is the count and value the exact decimal sum: damage points for hits,
  seconds for survival and for the dimension "observed" of combat_density.
  Metrics are the keys of METRICS. subdimension is the distance bin of
  weapon_hits and weapon_kills. Locations are "x:y" cells of CELL_M metres.
- first_hit_distance and third_party need the episode rule. Their contributions
  have status "unavailable", reason "rule_not_run" and null n and value. The
  episode columns of combat_statistics are null for the same reason.
- hit_share and kill_share divide by known_hits and known_kills, the hits and
  kills with a known weapon in the same shard, map, mode, phase and distance_bin.
  The bins "*" and "unknown" have their own denominators. The share of the weapon
  "unknown" and any rate with the denominator 0 are null.
- Before publication every row and column of the five statistics tables is
  compared with values computed from Silver without contributions. A difference
  raises BatchError "{table} differs from Silver". Doubles may differ by 1e-9
  relative, or absolute below 1. NaN and infinity are always refused.
- contributions is compared with Silver too: n of every metric and the damage of
  valid hits per cohort, n and value of survival, combat_hits and combat_density
  per match, phase and dimension. Decimals are exact and null is not 0. The error
  is "contributions differ from Silver" or "contributions differs from Silver by
  match".
- hits_per_minute uses only hits and time between a valid start and end, split by
  phase. Both bounds are included and compared with every digit of the source.
  observed_s has whole microseconds. Without both marks observed_s and the rate
  are null.
- kills, hits and damage are null if no match in the group has a valid roster.
- eligible_count and missing_count are matches with and without a valid roster in
  player_statistics and team_statistics, hits and kills with and without a known
  weapon and bin in weapon_statistics, and valid hits and damage rows without
  usable data in combat_statistics.
- A player or team with no kill or damage has 0 in the phase "*". Other phases
  only have rows for activity.
- tournament_statistics is empty while Silver has no verified tournament_id.
"""

from pipelines.spark.batch import BatchResult, run_batch
from pipelines.spark.contract import (
    BATCH_VERSION,
    CELL_M,
    CODECS,
    CONFIG,
    GOLD_KEYS,
    GOLD_SCHEMAS,
    LAYOUTS,
    METRICS,
    UNAVAILABLE_METRICS,
    BatchError,
    order_sql,
)
from pipelines.spark.lake import read_batch_table, verify_batch
from pipelines.spark.measure import compare_storage
from pipelines.spark.parity import compare_silver

__all__ = [
    "BATCH_VERSION",
    "BatchError",
    "BatchResult",
    "CELL_M",
    "CODECS",
    "CONFIG",
    "GOLD_KEYS",
    "GOLD_SCHEMAS",
    "LAYOUTS",
    "METRICS",
    "UNAVAILABLE_METRICS",
    "compare_silver",
    "compare_storage",
    "order_sql",
    "read_batch_table",
    "run_batch",
    "verify_batch",
]
