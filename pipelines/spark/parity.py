"""The published TASK-006 snapshot as oracle, and the comparison with it."""

import json
import os
import stat
from dataclasses import dataclass
from functools import partial
from pathlib import Path

from pyspark.sql.types import LongType, StringType, StructField, StructType

from pipelines.normalize import (
    CONFIG,
    PRIMARY_KEYS,
    SCHEMA_VERSION,
    SCHEMAS,
    TRANSFORM_VERSION,
)
from pipelines.normalize.values import dump_json
from pipelines.spark.contract import BatchError, order_sql
from pipelines.spark.lake import (
    file_digest,
    local_uri,
    open_session,
    read_batch_table,
    row_line,
)

_LINES = StructType([
    StructField(name, StringType(), False)
    for name in ("side", "table_name", "pk", "line")])
_POSITIONS = StructType([
    StructField("shard", StringType(), False),
    StructField("match_id", StringType(), False),
    StructField("event_index", LongType(), False),
    StructField("position", LongType(), False),
])
_COUNTS = ("expected", "actual", "missing", "extra", "changed", "duplicates")


@dataclass(frozen=True)
class Reference:
    path: Path
    snapshot_id: str
    entries: list  # manifest entry of every match
    json_bytes: int  # all Silver JSONL files
    manifest_sha256: str


def load_reference(path):
    """Verify a snapshot of normalize_snapshot. Raises BatchError."""
    path = Path(path).resolve()
    try:
        if not stat.S_ISDIR(os.lstat(path / "silver").st_mode):
            raise BatchError("reference is not a snapshot")
        digest = file_digest(path / "manifest.json")["sha256"]
        manifest = json.loads((path / "manifest.json").read_text("ascii"))
        if (manifest["schema_version"], manifest["transform_version"],
                manifest["config"]) != (SCHEMA_VERSION, TRANSFORM_VERSION, CONFIG):
            raise BatchError("reference was built with other rules")
        size = 0
        for table in SCHEMAS:
            name = f"silver/{table}.jsonl"
            want = manifest["outputs"][name]
            found = file_digest(path / name)
            if found != {"bytes": want["bytes"], "sha256": want["sha256"]}:
                raise BatchError("reference checksum mismatch in " + table)
            size += found["bytes"]
        entries = manifest["matches"]
        keys = {(entry["shard"], entry["match_id"]) for entry in entries}
        if not entries or len(keys) != len(entries):
            raise BatchError("reference has no matches or repeats one")
        return Reference(path, manifest["snapshot_id"], entries, size, digest)
    except (OSError, ValueError, KeyError, TypeError):
        raise BatchError("reference is not readable") from None


def compare_silver(spark, batch_path, reference_path):
    """Compare a published batch with a reference, see compare_frames."""
    frames = {table: read_batch_table(spark, batch_path, table)
              for table in SCHEMAS}
    return compare_frames(open_session(spark, 2), frames,
                          load_reference(reference_path))


def compare_frames(session, frames, reference):
    """Compare every row and column by primary key, and the order of events.

    Returns {"equal": bool, "order_mismatches": int, "tables": {table: counts}}
    with the counts expected, actual, missing, extra, changed and duplicates.
    """
    context = session.sparkContext
    parts = []
    for table in SCHEMAS:
        parts.append(frames[table].rdd.map(partial(_actual, table)))
        parts.append(_reference_lines(context, reference, table)
                     .map(partial(_expected, table)))
    session.createDataFrame(context.union(parts), _LINES) \
        .createOrReplaceTempView("parity_lines")
    rows = session.sql("""
        WITH keys AS (
            SELECT table_name, pk,
                   sum(IF(side = 'expected', 1, 0)) AS e,
                   sum(IF(side = 'actual', 1, 0)) AS a,
                   count(DISTINCT line) AS variants
            FROM parity_lines GROUP BY table_name, pk)
        SELECT table_name, sum(e) AS expected, sum(a) AS actual,
               sum(IF(a = 0, 1, 0)) AS missing,
               sum(IF(e = 0, 1, 0)) AS extra,
               sum(IF(e > 0 AND a > 0 AND variants > 1, 1, 0)) AS changed,
               sum(IF(e > 1 OR a > 1, 1, 0)) AS duplicates
        FROM keys GROUP BY table_name""").collect()
    tables = {table: dict.fromkeys(_COUNTS, 0) for table in SCHEMAS}
    for row in rows:
        tables[row["table_name"]] = {name: row[name] for name in _COUNTS}
    order = _order_mismatches(session, frames["events"], reference)
    wrong = any(counts[name] for counts in tables.values()
                for name in ("missing", "extra", "changed", "duplicates"))
    return {"equal": not wrong and order == 0, "order_mismatches": order,
            "tables": tables}


def _reference_lines(context, reference, table):
    return context.textFile(
        local_uri(reference.path / "silver" / (table + ".jsonl")))


def _actual(table, row):
    columns = SCHEMAS[table]
    values = dict(zip((column[0] for column in columns), row))
    key = dump_json([values[name] for name in PRIMARY_KEYS[table]])
    return "actual", table, key, row_line(columns, row)


def _expected(table, line):
    values = json.loads(line)
    key = dump_json([values[name] for name in PRIMARY_KEYS[table]])
    return "expected", table, key, line


def _order_mismatches(session, events, reference):
    """Events whose rank in their match differs from the reference file."""
    positions = _reference_lines(session.sparkContext, reference, "events") \
        .zipWithIndex().map(_position)
    session.createDataFrame(positions, _POSITIONS) \
        .createOrReplaceTempView("parity_expected")
    # The caller may have read the frame in another session with other views.
    session.createDataFrame(
        events.select("shard", "match_id", "event_index", "event_at").rdd,
        StructType([*_POSITIONS.fields[:3],
                    StructField("event_at", StringType(), True)]),
    ).createOrReplaceTempView("parity_actual")
    return session.sql(f"""
        WITH e AS (
            SELECT shard, match_id, event_index, row_number() OVER (
                PARTITION BY shard, match_id ORDER BY position) AS place
            FROM parity_expected),
        a AS (
            SELECT shard, match_id, event_index, row_number() OVER (
                PARTITION BY shard, match_id
                ORDER BY {', '.join(order_sql())}) AS place
            FROM parity_actual)
        SELECT count(*) AS n FROM e FULL OUTER JOIN a
            ON e.shard = a.shard AND e.match_id = a.match_id
            AND e.event_index = a.event_index
        WHERE NOT (e.place <=> a.place)""").first()["n"]


def _position(item):
    line, position = item
    row = json.loads(line)
    return row["shard"], row["match_id"], row["event_index"], position
