"""Bronze to Silver on Spark with the normalization rules of TASK-006.

A pair is split into one row per raw array element. These rows may be in any
partition. They are brought together again by match and sorted by raw index
before normalize_match sees them, so a cut through a match changes nothing.
"""

import json
import re
from functools import partial
from itertools import groupby

from pyspark.sql.types import (
    BinaryType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from pipelines.normalize import SCHEMAS, PairError, load_pair, normalize_match
from pipelines.normalize.bronze import bronze_path
from pipelines.normalize.contract import lineage, make_row
from pipelines.spark.contract import UNKNOWN, BatchError, struct_of

HEADER = -1  # event_index of the row that describes the pair
_DIGESTS = ("match_sha256", "telemetry_sha256", "manifest_sha256")
_KINDS = {"manifest": "manifests", "match": "matches", "telemetry": "telemetry"}
_SPACE = re.compile(r"[ \t\n\r]*")

# The header has the match document, the number of elements and, if telemetry is
# not a strict JSON array, all of telemetry as payload. stage and reason are set
# if the pair could not be loaded. Other rows have one element as payload.
RAW_SCHEMA = StructType([
    StructField("shard", StringType(), False),
    StructField("match_id", StringType(), False),
    StructField("event_index", LongType(), False),
    StructField("total", LongType(), True),
    StructField("stage", StringType(), True),
    StructField("reason", StringType(), True),
    StructField("match", BinaryType(), True),
    StructField("payload", BinaryType(), True),
])


def split_array(raw):
    """Source bytes of every array element, None if raw is not a strict array."""
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return None
    decoder = json.JSONDecoder(parse_constant=_refuse)
    position = _skip(text, 0)
    if text[position:position + 1] != "[":
        return None
    position = _skip(text, position + 1)
    items = []
    if text[position:position + 1] != "]":
        while True:
            try:
                _, end = decoder.raw_decode(text, position)
            except (ValueError, RecursionError):
                return None
            items.append(text[position:end].encode("utf-8"))
            position = _skip(text, end)
            mark = text[position:position + 1]
            if mark == "]":
                break
            if mark != ",":
                return None
            position = _skip(text, position + 1)
    return items if _skip(text, position + 1) == len(text) else None


def _skip(text, position):
    return _SPACE.match(text, position).end()


def _refuse(name):
    raise ValueError("JSON has no " + name)


def read_bronze(session, data_root, entries, partitions):
    """Raw rows of the matches in a reference manifest, see RAW_SCHEMA."""
    keys = session.sparkContext.parallelize(
        entries, max(1, min(partitions, len(entries))))
    return session.createDataFrame(
        keys.flatMap(partial(_load, str(data_root))), RAW_SCHEMA)


def _load(data_root, entry):
    shard, match_id = entry["shard"], entry["match_id"]
    try:
        pair = load_pair(data_root, shard, match_id)
    except PairError as error:
        if any(entry[name] is not None for name in _DIGESTS):
            raise BatchError("Bronze changed after the reference") from None
        yield (shard, match_id, HEADER, None, error.stage, error.reason,
               None, None)
        return
    if any(getattr(pair, name) != entry[name] for name in _DIGESTS):
        raise BatchError("Bronze changed after the reference")
    items = split_array(pair.telemetry_bytes)
    whole = pair.telemetry_bytes if items is None else None
    items = items or []
    yield (shard, match_id, HEADER, len(items), None, None, pair.match_bytes,
           whole)
    for index, item in enumerate(items):
        yield shard, match_id, index, None, None, None, None, item


def normalize_raw(raw, snapshot_id, partitions, date_length):
    """RDD of (table, row values + partition values) for every Silver table."""
    grouped = raw.repartition(partitions, "shard", "match_id") \
        .sortWithinPartitions("shard", "match_id", "event_index")
    return grouped.rdd.mapPartitions(
        partial(_normalize_partition, snapshot_id, date_length))


def _match_of(row):
    return row[0], row[1]


def _normalize_partition(snapshot_id, date_length, rows):
    for (shard, match_id), group in groupby(rows, key=_match_of):
        tables = _normalize(shard, match_id, snapshot_id, group)
        matches = tables.get("matches")
        created = matches[0]["created_at"] if matches else None
        date = created[:date_length] if created else UNKNOWN
        for table, items in tables.items():
            for item in items:
                yield table, (*item.values(), shard, date)


def _normalize(shard, match_id, snapshot_id, group):
    _, _, index, total, stage, reason, match, whole = next(group)
    if index != HEADER:
        raise BatchError("raw rows of a match have no header")
    items = []
    for row in group:
        if row[2] != len(items):
            raise BatchError("raw rows of a match are not contiguous")
        items.append(bytes(row[7]))
    if stage is None:
        if len(items) != total:
            raise BatchError("raw rows of a match are missing")
        telemetry = (b"[" + b",".join(items) + b"]" if whole is None
                     else bytes(whole))
        try:
            return normalize_match(bytes(match), telemetry, shard=shard,
                                   match_id=match_id,
                                   snapshot_id=snapshot_id).tables
        except PairError as error:
            stage, reason = error.stage, error.reason
    base = lineage(shard, match_id, snapshot_id)
    return {
        "rejects": [make_row("rejects", base, stage=stage, reason=reason,
                             raw_path=bronze_path(_KINDS[stage], shard, match_id))],
        "quality": [make_row("quality", base, feature="pair", event_type="*",
                             eligible=False, reason=reason, input_count=1,
                             accepted_count=0, rejected_count=1)],
    }


def silver_frames(session, rows):
    """DataFrame of every Silver table, with the partition columns."""
    return {
        table: session.createDataFrame(
            rows.filter(partial(_is_table, table)).map(_values),
            struct_of(table, partitioned=True))
        for table in SCHEMAS
    }


def _is_table(table, item):
    return item[0] == table


def _values(item):
    return item[1]
