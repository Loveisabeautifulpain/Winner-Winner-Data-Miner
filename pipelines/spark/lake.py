"""Local Parquet files: sessions, reading, writing, digests and publication."""

import hashlib
import json
import os
import platform
import stat
from functools import partial
from pathlib import Path

from pyspark.sql import functions as F

from pipelines.normalize import PRIMARY_KEYS
from pipelines.normalize.values import dump_json
from pipelines.spark.contract import (
    PARTITION_COLUMNS,
    BatchError,
    columns_of,
    layer_of,
    order_sql,
    struct_of,
)

MANIFEST_FILE = "manifest.json"
_MODULUS = 1 << 256


def open_session(spark, partitions):
    """Session with its own views and settings on the same Spark context."""
    session = spark.newSession()
    for name, value in {
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.ansi.enabled": "false",
        "spark.sql.adaptive.enabled": "false",  # stable number of files
        "spark.sql.shuffle.partitions": str(partitions),
        "spark.sql.sources.partitionColumnTypeInference.enabled": "false",
    }.items():
        session.conf.set(name, value)
    return session


def versions(spark):
    jvm = spark.sparkContext._jvm
    return {
        "python": platform.python_version(),
        "java": jvm.java.lang.System.getProperty("java.version"),
        "spark": spark.version,
        "scala": jvm.scala.util.Properties.versionNumberString(),
    }


def local_uri(path):
    return "file://" + str(path)


def table_path(root, table):
    return Path(root) / layer_of(table) / table


def write_table(frame, path, codec, partitioned=False):
    writer = frame.write.mode("error").option("compression", codec)
    if partitioned:
        writer = writer.partitionBy(*PARTITION_COLUMNS)
    writer.parquet(local_uri(path))


def sort_silver(frame, table):
    """Sort within partitions, so that every file is ordered by match."""
    if table == "events":
        rest = order_sql()
    else:
        rest = PRIMARY_KEYS[table][2:]
    return frame.sortWithinPartitions(
        *PARTITION_COLUMNS, "shard", "match_id", *[F.expr(name) for name in rest])


def scan_path(spark, path, table):
    """DataFrame of the files at path, including any partition columns."""
    return spark.read.schema(struct_of(table)).parquet(local_uri(path))


def read_batch_table(spark, batch_path, table):
    """DataFrame of a Silver or Gold table with its contract columns.

    Rows have no order. Sort events with order_sql, because event_at is text.
    """
    path = table_path(Path(batch_path).resolve(), table)
    return scan_path(spark, path, table).select(
        *[column[0] for column in columns_of(table)])


def row_line(columns, row):
    """Canonical JSON of a row. For Silver this is the line of the reference."""
    return dump_json({
        name: str(value) if kind == "decimal" and value is not None else value
        for (name, kind, _), value in zip(columns, row)
    })


def logical_digests(session, frames, columns=columns_of):
    """Rows and a digest per table that ignores order, files and partitions.

    columns(table) gives the contract columns of tables outside this package.
    """
    parts = [frame.rdd.map(partial(_digest_row, table, columns(table)))
             for table, frame in frames.items()]
    found = session.sparkContext.union(parts).reduceByKey(_add, 2).collectAsMap()
    return {
        table: {"rows": found.get(table, (0, 0))[0],
                "digest": f"{found.get(table, (0, 0))[1]:064x}"}
        for table in frames
    }


def _digest_row(table, columns, row):
    line = row_line(columns, row).encode("ascii")
    return table, (1, int.from_bytes(hashlib.sha256(line).digest(), "big"))


def _add(left, right):
    return left[0] + right[0], (left[1] + right[1]) % _MODULUS


def file_digest(path, sync=False):
    """Bytes and SHA-256 of a regular file. Refuses links and special files."""
    if not stat.S_ISREG(os.lstat(path).st_mode):
        raise BatchError("not a regular file")
    digest = hashlib.sha256()
    size = 0
    with open(path, "rb") as file:
        for chunk in iter(lambda: file.read(1 << 20), b""):
            digest.update(chunk)
            size += len(chunk)
        if sync:
            os.fsync(file.fileno())
    return {"bytes": size, "sha256": digest.hexdigest()}


def data_files(root):
    """Parquet files below root.

    Spark reads any file whose name does not start with "_" or ".", whatever its
    suffix. So everything except Parquet and the metadata that a Spark write
    leaves raises BatchError, as do links and special files.
    """
    root = Path(root)
    found = []
    for path in sorted(root.rglob("*")):
        mode = os.lstat(path).st_mode
        if stat.S_ISLNK(mode):
            raise BatchError("batch contains a symlink")
        if stat.S_ISDIR(mode):
            continue
        if not stat.S_ISREG(mode):
            raise BatchError("batch contains a special file")
        if path.suffix == ".parquet" and path.name[0] not in "._":
            found.append(path)
        elif not _is_metadata(root, path):
            raise BatchError("batch contains an unexpected file")
    return found


def _is_metadata(root, path):
    """Batch manifest, _SUCCESS, or the .name.crc of a file next to it."""
    name = path.name
    if path == root / MANIFEST_FILE or name == "_SUCCESS":
        return True
    return (name.startswith(".") and name.endswith(".crc")
            and len(name) > len("..crc")
            and os.path.lexists(path.with_name(name[1:-len(".crc")])))


def describe_files(root):
    return {path.relative_to(root).as_posix(): file_digest(path, sync=True)
            for path in data_files(root)}


def write_manifest(root, manifest):
    with open(Path(root) / MANIFEST_FILE, "w", encoding="ascii") as file:
        file.write(dump_json(manifest) + "\n")
        file.flush()
        os.fsync(file.fileno())


def verify_batch(batch_path):
    """Manifest of a published batch whose files are complete and unchanged."""
    root = Path(batch_path)
    try:
        if not stat.S_ISDIR(os.lstat(root).st_mode):
            raise BatchError("batch path is not a regular directory")
        file_digest(root / MANIFEST_FILE)
        manifest = json.loads((root / MANIFEST_FILE).read_text("ascii"))
        found = {path.relative_to(root).as_posix(): file_digest(path)
                 for path in data_files(root)}
        if found != manifest["files"]:
            raise BatchError("batch files differ from their manifest")
    except (OSError, ValueError, KeyError, TypeError):
        raise BatchError("batch is not readable") from None
    return manifest


def publish(staging, target, manifest):
    """Rename staging to target. Return (published manifest, reused).

    An existing batch is verified and compared, never changed.
    """
    if not os.path.lexists(target):
        try:
            os.rename(staging, target)
        except OSError:
            if not os.path.lexists(target):
                raise
        else:
            descriptor = os.open(target.parent, os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            return manifest, False
    existing = verify_batch(target)
    if _logical(existing) != _logical(manifest):
        raise BatchError("a different batch with this ID already exists")
    return existing, True


def _logical(manifest):
    return {table: (entry["rows"], entry["digest"])
            for table, entry in manifest["tables"].items()}
