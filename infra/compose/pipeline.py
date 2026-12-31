"""Run the batch pipeline on collected data. See pipeline.yaml for the container.

build [--limit N]   Bronze -> Normalize -> Spark -> Silver and Gold batch
publish --batch ID  batch -> PostgreSQL. An earlier ID rolls back to it
dashboard           Streamlit on port 8501

WWDM_STORAGE_BACKEND decides where Bronze and the batches are: S3, or /data and
/scratch. Local copies are removed once the batch is in S3.
"""

import argparse
import json
import os
import re
import resource
import shutil
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

from pipelines import storage
from pipelines.normalize import SnapshotError, normalize_snapshot
from pipelines.normalize.bronze import list_keys

DATA = Path("/data")
SCRATCH = Path("/scratch")
BATCHES = SCRATCH / "batches"
MATCHES_PER_PARTITION = 8  # raw matches of about 20 MB, two tasks in 4 GB


def say(step, started, **values):
    print(json.dumps({"step": step, "seconds": round(time.monotonic() - started, 1),
                      **values}, default=str), flush=True)


def build(limit):
    from pyspark.sql import SparkSession

    from pipelines.spark import run_batch

    keys, unsafe = list_keys(DATA)
    keys = keys[:limit] if limit else keys
    partitions = max(2, -(-len(keys) // MATCHES_PER_PARTITION))
    started = time.monotonic()
    reference = normalize_snapshot(DATA, SCRATCH / "reference", keys)
    entries = reference.manifest["matches"]
    say("normalize", started, matches=len(entries), ignored_names=unsafe,
        failed=sum(entry["status"] == "failed" for entry in entries))

    started = time.monotonic()
    # Shuffles of real data do not fit into the tmpfs of the container.
    with tempfile.TemporaryDirectory(prefix="spark-", dir=SCRATCH,
                                     ignore_cleanup_errors=True) as folder:
        os.environ["SPARK_LOCAL_DIRS"] = folder
        spark = SparkSession.builder.appName("wwdm-pipeline") \
            .config("spark.ui.showConsoleProgress", "false").getOrCreate()
        try:
            spark.sparkContext.setLogLevel("ERROR")
            batch = run_batch(spark, DATA, reference.path, BATCHES,
                              partitions=partitions)
        finally:
            spark.stop()
    shutil.rmtree(reference.path)
    say("spark", started, batch=batch.batch_id, files=len(batch.manifest["files"]),
        bytes=sum(item["bytes"] for item in batch.manifest["files"].values()))

    if storage.uses_s3():
        started = time.monotonic()
        uploaded = storage.upload_batch(batch.path, batch.batch_id)
        shutil.rmtree(batch.path)
        say("upload", started, uploaded=uploaded)
    print("next: publish --batch " + batch.batch_id)


def publish(batch_id):
    from services.serving import (
        canonical_state,
        connect,
        current,
        install,
        load_batch,
        publish_snapshot,
    )

    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="publish-", dir=SCRATCH) as folder:
        path = BATCHES / batch_id
        if storage.uses_s3():
            path = storage.download_batch(batch_id, Path(folder) / batch_id)
        snapshot = load_batch(path)
    with closing(connect()) as conn:
        install(conn)
        result = publish_snapshot(conn, snapshot,
                                  expected_generation=current(conn)["generation"])
        state = canonical_state(conn)
    say("publish", started, generation=result.generation, reused=result.reused,
        peak_mb=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024,
        **{name: state[name] for name in ("match_count", "hits", "kills", "damage")})


def batch_id(value):
    if not re.fullmatch(r"b1-[0-9a-f]{32}", value):
        raise argparse.ArgumentTypeError("want b1- and 32 hex digits")
    return value


def positive(value):
    if int(value) < 1:
        raise argparse.ArgumentTypeError("want a positive number")
    return int(value)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="pipeline")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("build").add_argument(
        "--limit", type=positive, help="only the first N matches, default all")
    commands.add_parser("publish").add_argument("--batch", type=batch_id, required=True)
    commands.add_parser("dashboard")
    args = parser.parse_args(argv)
    if args.command == "dashboard":
        os.execvp("streamlit", [
            "streamlit", "run", "apps/dashboard/app.py", "--server.address", "0.0.0.0",
            "--server.headless", "true", "--browser.gatherUsageStats", "false"])
    try:
        if args.command == "build":
            build(args.limit)
        else:
            publish(args.batch)
    except (storage.StorageError, SnapshotError) as error:
        sys.exit(f"{args.command}: {error}")


if __name__ == "__main__":
    main()
