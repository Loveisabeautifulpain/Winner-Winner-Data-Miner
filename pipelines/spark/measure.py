"""Bytes, files and scans per codec and date partition on one snapshot."""

import shutil
import statistics
import tempfile
import time
from pathlib import Path
from urllib.parse import unquote, urlparse

from py4j.protocol import Py4JError
from pyspark.errors import PySparkException
from pyspark.sql import functions as F

from pipelines.spark.batch import check_output
from pipelines.spark.contract import CODECS, LAYOUTS, UNKNOWN, BatchError
from pipelines.spark.lake import (
    data_files,
    logical_digests,
    open_session,
    read_batch_table,
    scan_path,
    sort_silver,
    verify_batch,
    versions,
    write_table,
)


def compare_storage(spark, batch_path, work_root, *, codecs=CODECS,
                    layouts=tuple(LAYOUTS), repeats=3, partitions=2,
                    map_name=None, mode=None, dates=None):
    """Write the Silver events of a batch once per codec and layout and scan them.

    There are two scans. map_mode filters on one map and mode, dates on an
    inclusive range of UTC days (first, last) of match creation. The defaults
    come from the snapshot. Each scan has one warm-up run that is not reported.
    files_read and bytes_read cover the files that hold rows after partition
    pruning, as whole files, so column pruning is not included.

    Raises BatchError if any variant holds other rows or gives another answer.
    Timings of a small local run show that the scans work, not which is faster.
    """
    if (not codecs or not set(codecs) <= set(CODECS)
            or not layouts or not set(layouts) <= set(LAYOUTS)):
        raise ValueError("unknown codec or layout")
    if type(repeats) is not int or repeats < 1:
        raise ValueError("repeats must be a positive integer")
    batch_path = Path(batch_path).resolve()
    work_root = check_output(work_root, batch_path)
    manifest = verify_batch(batch_path)
    if not manifest["tables"]["events"]["rows"]:
        raise BatchError("the snapshot has no events to measure")
    work_root.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix=".measure-", dir=work_root))
    try:
        session = open_session(spark, partitions)
        events = read_batch_table(session, batch_path, "events")
        matches = read_batch_table(session, batch_path, "matches").select(
            "shard", "match_id",
            F.coalesce("map", F.lit(UNKNOWN)).alias("map"),
            F.coalesce("mode", F.lit(UNKNOWN)).alias("mode"),
            F.coalesce(F.substring("created_at", 1, 10), F.lit(UNKNOWN))
            .alias("day")).cache()
        first = matches.orderBy("day", "shard", "match_id").first()
        query = {
            "map": map_name or first["map"],
            "mode": mode or first["mode"],
            "dates": list(dates or (first["day"], first["day"])),
        }
        variants = []
        answers = set()
        for layout in layouts:
            for codec in codecs:
                path = work / f"{layout}-{codec}"
                _write(events, matches, path, codec, LAYOUTS[layout], partitions)
                digest = logical_digests(session, {
                    "events": scan_path(session, path, "events").select(
                        *events.columns)})["events"]
                if digest["digest"] != manifest["tables"]["events"]["digest"]:
                    raise BatchError("a storage variant holds other rows")
                scans = {
                    name: _measure(scan, repeats) for name, scan in _scans(
                        session, path, matches, query, LAYOUTS[layout]).items()}
                answers.add(tuple(tuple(scan.pop("answer"))
                                  for scan in scans.values()))
                files = data_files(path)
                variants.append({
                    "codec": codec, "layout": layout, "rows": digest["rows"],
                    "files": len(files),
                    "bytes": sum(file.stat().st_size for file in files),
                    "scans": scans,
                })
        matches.unpersist()
        if len(answers) != 1:
            raise BatchError("storage variants give different answers")
    except (Py4JError, PySparkException) as error:
        raise BatchError("Spark failed: " + type(error).__name__) from error
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return {
        "snapshot_id": manifest["snapshot_id"],
        "batch_id": manifest["batch_id"],
        "table": "events",
        "query": query,
        "repeats": repeats,
        "partitions": partitions,
        "versions": versions(spark),
        "variants": variants,
    }


def _write(events, matches, path, codec, length, partitions):
    keys = matches.select("shard", "match_id",
                          F.substring("day", 1, length).alias("part_date"))
    frame = events.join(F.broadcast(keys), ["shard", "match_id"]) \
        .select(*events.columns, F.col("shard").alias("part_shard"), "part_date") \
        .repartition(partitions, "shard", "match_id")
    write_table(sort_silver(frame, "events"), path, codec, partitioned=True)


def _scans(session, path, matches, query, length):
    """Filtered rows per scan. The date scan can skip partitions."""
    events = scan_path(session, path, "events")
    first, last = query["dates"]
    pruned = events.where(
        F.col("part_date").between(first[:length], last[:length]))
    keys = ["shard", "match_id"]
    return {
        "map_mode": (events, events.join(F.broadcast(matches.where(
            (F.col("map") == query["map"]) & (F.col("mode") == query["mode"])
        )), keys)),
        "dates": (pruned, pruned.join(F.broadcast(matches.where(
            F.col("day").between(first, last))), keys)),
    }


def _measure(scan, repeats):
    source, selected = scan
    answer = selected.agg(
        F.count(F.lit(1)).alias("events"),
        F.coalesce(F.sum(F.col("valid_for_combat").cast("long")), F.lit(0))
        .alias("hits"),
        F.sum(F.col("damage").cast("decimal(28,9)")).cast("string")
        .alias("damage"))
    seconds = []
    for attempt in range(repeats + 1):
        started = time.perf_counter()
        row = answer.first()
        if attempt:  # the first run warms up
            seconds.append(round(time.perf_counter() - started, 6))
    names = [item[0] for item in
             source.select(F.input_file_name()).distinct().collect()]
    sizes = [Path(unquote(urlparse(name).path)).stat().st_size for name in names]
    return {
        "answer": tuple(row),
        "events": row["events"],
        "files_read": len(sizes),
        "bytes_read": sum(sizes),
        "seconds": seconds,
        "median_s": statistics.median(seconds),
        "min_s": min(seconds),
        "max_s": max(seconds),
    }
