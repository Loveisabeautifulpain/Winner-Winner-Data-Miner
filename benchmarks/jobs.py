"""Spark jobs that are measured, and the end-to-end latency of path B.

reference_silver and spark_silver have the same scope, verified Bronze to written
Silver. run_batch also builds Gold and compares with the reference, so its time must
not be compared with normalize_snapshot.
"""

import hashlib
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import functions as F

from benchmarks.flow import latency
from benchmarks.repeat import BenchmarkError
from pipelines.normalize import SCHEMAS, normalize_snapshot
from pipelines.normalize.snapshot import table_path as reference_file
from pipelines.spark.batch import check_output
from pipelines.spark.contract import LAYOUTS, struct_of
from pipelines.spark.lake import (
    local_uri,
    logical_digests,
    open_session,
    read_batch_table,
    sort_silver,
    table_path,
    write_table,
)
from pipelines.spark.parity import load_reference
from pipelines.spark.silver import normalize_raw, read_bronze, silver_frames
from pipelines.stream import open_ledger, run_stream
from services.serving import InvalidInput, fetch, read_ledger, write_sessions

SILVER_SCOPE = "bronze_to_silver"
_MODULUS = 1 << 256


# Reference and Spark

def reference_silver(data_root, output_root):
    """Path of a snapshot of the Python reference."""
    return normalize_snapshot(data_root, output_root).path


def reference_digests(snapshot_path):
    """{table: {"rows", "digest"}} like the manifest of a Spark batch, in Python."""
    found = {}
    for table in SCHEMAS:
        rows = total = 0
        with open(reference_file(snapshot_path, table), "rb") as file:
            for line in file:
                rows += 1
                total += int.from_bytes(
                    hashlib.sha256(line.rstrip(b"\n")).digest(), "big")
        found[table] = {"rows": rows, "digest": f"{total % _MODULUS:064x}"}
    return found


def spark_silver(spark, data_root, reference_path, output, *, partitions=2,
                 codec="snappy"):
    """Write the Silver Parquet of a snapshot to a new directory and return it.

    The transformation is the one of run_batch, without Gold, parity and manifest.
    """
    output = check_output(output, Path(data_root) / "bronze", reference_path)
    reference = load_reference(reference_path)
    session = open_session(spark, partitions)
    raw = read_bronze(session, Path(data_root).resolve(), reference.entries, partitions)
    rows = normalize_raw(raw, reference.snapshot_id, partitions, LAYOUTS["month"])
    rows.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        for table, frame in silver_frames(session, rows).items():
            write_table(sort_silver(frame, table), table_path(output, table), codec,
                        partitioned=True)
    finally:
        rows.unpersist()
    return output


def spark_digests(spark, path):
    session = open_session(spark, 2)
    return logical_digests(session, {
        table: read_batch_table(session, path, table) for table in SCHEMAS})


# JSON and Parquet

def scan_events(spark, source, path):
    """The same aggregate over the Silver events of a JSONL snapshot or a batch.

    source is "json" with the path of a snapshot, or "parquet" with the one of a
    batch. Returns [(event_type, events, hits, damage)].
    """
    session = open_session(spark, 2)
    if source == "json":
        events = session.read.schema(struct_of("events")).json(
            local_uri(reference_file(Path(path).resolve(), "events")))
    elif source == "parquet":
        events = read_batch_table(session, path, "events")
    else:
        raise ValueError("source must be json or parquet")
    rows = events.groupBy("event_type").agg(
        F.count(F.lit(1)).alias("events"),
        F.sum(F.col("valid_for_combat").cast("long")).alias("hits"),
        F.sum(F.col("damage").cast("decimal(28,9)")).cast("string").alias("damage"),
    ).collect()
    return sorted(tuple(row) for row in rows)


# Latency of path B

def follow(spark, config, conn, publish, *, backlog_sessions, timeout_s=240,
           poll_s=0.1):
    """Latency of one live session, from ingestion_time to the readable session_view.

    The stream first catches up with backlog_sessions, the sessions that are in the
    topic already. Then publish() runs in a thread and returns the report of the
    publisher, while every new state of the ledger is written to PostgreSQL. An event
    is visible when session_view has it. Waiting for the poll is part of the latency.
    """
    deadline = time.monotonic() + timeout_s
    stop, errors = threading.Event(), []

    def consume():
        try:
            run_stream(spark, config, stop=stop)
        except Exception as error:  # reported by the caller's thread
            errors.append(error)

    def state():
        if errors:
            raise BenchmarkError("the stream failed: " + type(errors[0]).__name__)
        if time.monotonic() > deadline:
            raise BenchmarkError("the stream did not catch up in time")
        time.sleep(poll_s)
        try:
            return list(read_ledger(config.directory / "ledger.db", config.mode))
        except InvalidInput:
            return []  # the ledger was not created yet

    thread = threading.Thread(target=consume, daemon=True)
    started = time.monotonic()
    thread.start()
    try:
        known = state()
        while sum(row.status == "complete" for row in known) < backlog_sessions:
            known = state()
        catch_up_s = time.monotonic() - started
        old = {row.simulation_id for row in known}
        visible, complete, session_id = {}, False, None
        with ThreadPoolExecutor(1) as pool:
            running = pool.submit(publish)
            while not complete:
                if running.done():
                    running.result()  # raises if the publisher failed
                for session in state():
                    if session.simulation_id in old:
                        continue
                    session_id = session.simulation_id
                    write_sessions(conn, [session])
                    row, = fetch(conn, "session_view", simulation_id=session_id)
                    now = time.time()
                    if row["event_count"] != len(session.events):
                        raise BenchmarkError("session_view lacks events")
                    for event in session.events:
                        visible.setdefault(event.event_index, now)
                    complete = row["status"] == "complete"
            report = running.result()
    finally:
        stop.set()
        thread.join(60)
    if thread.is_alive() or errors or report["simulation_id"] != session_id:
        raise BenchmarkError("the stream did not stop cleanly")
    with open_ledger(config) as ledger:
        ingested = {row["event_index"]: row["ingestion_time"]
                    for row in ledger.events() if row["simulation_id"] == session_id}
        lag = ledger.rows("lag")
    return {"catch_up_s": catch_up_s, "report": report, "lag": lag,
            **latency(ingested, visible)}
