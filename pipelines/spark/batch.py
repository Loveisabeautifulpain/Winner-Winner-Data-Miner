"""Build, check and publish one batch."""

import hashlib
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path

from py4j.protocol import Py4JError
from pyspark import StorageLevel
from pyspark.errors import PySparkException

from pipelines.normalize import SCHEMAS
from pipelines.normalize.values import dump_json
from pipelines.spark import gold
from pipelines.spark.contract import (
    BATCH_VERSION,
    CODECS,
    CONFIG,
    GOLD_SCHEMAS,
    LAYOUTS,
    RULE_NOT_RUN,
    UNAVAILABLE_METRICS,
    BatchError,
    layer_of,
)
from pipelines.spark.lake import (
    describe_files,
    logical_digests,
    open_session,
    publish,
    read_batch_table,
    sort_silver,
    table_path,
    versions,
    write_manifest,
    write_table,
)
from pipelines.spark.parity import compare_frames, load_reference
from pipelines.spark.silver import normalize_raw, read_bronze, silver_frames


@dataclass(frozen=True)
class BatchResult:
    batch_id: str
    path: Path
    manifest: dict
    reused: bool  # an identical batch was already there


def run_batch(spark, data_root, reference_path, output_root, *, partitions=2,
              cut_partitions=None, codec="snappy", layout="month"):
    """Build Silver and Gold Parquet for the matches of a TASK-006 snapshot.

    Publishes output_root/{batch_id}/ only if Silver equals the reference and
    Gold adds up to Silver. partitions is the number of shuffle partitions.
    cut_partitions first scatters the raw events of every match over that many
    partitions. Neither changes the result or the batch ID.

    Raises ValueError for bad arguments and BatchError or OSError if nothing was
    published.
    """
    if codec not in CODECS or layout not in LAYOUTS:
        raise ValueError(f"codec must be in {CODECS}, layout in {tuple(LAYOUTS)}")
    for count in (partitions, 1 if cut_partitions is None else cut_partitions):
        if type(count) is not int or count < 1:
            raise ValueError("partition counts must be positive integers")
    data_root = Path(data_root).resolve()
    output = check_output(output_root, data_root / "bronze", reference_path)
    reference = load_reference(reference_path)
    identity = dump_json([BATCH_VERSION, CONFIG, reference.snapshot_id,
                          reference.manifest_sha256, codec, layout])
    batch_id = "b1-" + hashlib.sha256(identity.encode()).hexdigest()[:32]

    output.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=output))
    try:
        session = open_session(spark, partitions)
        parity = _write_silver(session, staging, data_root, reference, partitions,
                               cut_partitions, codec, LAYOUTS[layout])
        totals = _write_gold(session, staging, partitions, codec)
        frames = {table: read_batch_table(session, staging, table)
                  for table in (*SCHEMAS, *GOLD_SCHEMAS)}
        tables = logical_digests(session, frames)
        files = describe_files(staging)
        for table, entry in tables.items():
            prefix = f"{layer_of(table)}/{table}/"
            sizes = [item["bytes"] for name, item in files.items()
                     if name.startswith(prefix)]
            entry.update(files=len(sizes), bytes=sum(sizes))
        manifest = {
            "batch_version": BATCH_VERSION,
            "batch_id": batch_id,
            "snapshot_id": reference.snapshot_id,
            "reference_manifest_sha256": reference.manifest_sha256,
            "config": CONFIG,
            "codec": codec,
            "layout": layout,
            "partitions": partitions,
            "cut_partitions": cut_partitions,
            "versions": versions(spark),
            "matches": reference.entries,
            "reference_json_bytes": reference.json_bytes,
            "parity": parity,
            "totals": totals,
            "availability": _availability(tables),
            "tables": tables,
            "files": files,
        }
        write_manifest(staging, manifest)
        target = output / batch_id
        manifest, reused = publish(staging, target, manifest)
    except (Py4JError, PySparkException) as error:
        raise BatchError("Spark failed: " + type(error).__name__) from error
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return BatchResult(batch_id, target, manifest, reused)


def check_output(output_root, *inputs):
    """Resolved output directory, outside Git and outside every input."""
    output = Path(output_root).resolve()
    for directory in (output, *output.parents):
        if (directory / ".git").exists():
            raise ValueError("output must be outside any Git work tree")
    for path in inputs:
        path = Path(path).resolve()
        if output == path or path in output.parents:
            raise ValueError("output must not be inside an input")
    return output


def _write_silver(session, staging, data_root, reference, partitions,
                  cut_partitions, codec, date_length):
    raw = read_bronze(session, data_root, reference.entries, partitions)
    if cut_partitions is not None:
        raw = raw.repartition(cut_partitions)
    rows = normalize_raw(raw, reference.snapshot_id, partitions, date_length)
    rows.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        for table, frame in silver_frames(session, rows).items():
            write_table(sort_silver(frame, table), table_path(staging, table),
                        codec, partitioned=True)
    finally:
        rows.unpersist()
    # Compare what was written, not what was meant to be written.
    parity = compare_frames(
        session,
        {table: read_batch_table(session, staging, table) for table in SCHEMAS},
        reference)
    if not parity["equal"]:
        wrong = {table: counts for table, counts in parity["tables"].items()
                 if any(counts[name] for name in
                        ("missing", "extra", "changed", "duplicates"))}
        raise BatchError(
            "Silver differs from the reference: " + dump_json(wrong)
            + f", {parity['order_mismatches']} events out of order")
    return parity


def _write_gold(session, staging, partitions, codec):
    gold.create_views(session, {
        table: read_batch_table(session, staging, table) for table in SCHEMAS})
    facts = [session.table(name).persist(StorageLevel.MEMORY_AND_DISK)
             for name in ("hits", "kills")]
    try:
        gold.check_silver(session)
        for table, build in gold.BUILDERS.items():
            frame = gold.shape(build(session), table)
            if table == "contributions":
                frame = frame.repartition(partitions, "shard", "match_id")
            else:
                frame = frame.coalesce(1)  # one small file per snapshot
            write_table(frame, table_path(staging, table), codec)
            read_batch_table(session, staging, table) \
                .createOrReplaceTempView(table)
            gold.check_keys(session, table)
            if table == "contributions":
                gold.create_expanded(session)
        return gold.reconcile(session)
    finally:
        for frame in facts:
            frame.unpersist()


def _availability(tables):
    """Metrics that this snapshot cannot support, with the reason."""
    missing = dict.fromkeys((*UNAVAILABLE_METRICS, "episodes"), RULE_NOT_RUN)
    if not tables["tournament_statistics"]["rows"]:
        missing["tournament_statistics"] = "no_verified_tournament_link"
    return {name: {"status": "unavailable", "reason": reason}
            for name, reason in sorted(missing.items())}
