"""Turn a set of Bronze pairs into one immutable, reproducible snapshot."""

import hashlib
import json
import os
import shutil
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path

from pipelines.normalize.bronze import (
    bronze_path,
    list_keys,
    load_pair,
    safe_component,
)
from pipelines.normalize.contract import (
    CONFIG,
    PRIMARY_KEYS,
    SCHEMA_VERSION,
    SCHEMAS,
    TRANSFORM_VERSION,
    PairError,
    lineage,
    make_row,
    source_type,
)
from pipelines.normalize.report import ReportBuilder
from pipelines.normalize.transform import normalize_match
from pipelines.normalize.values import dump_json

REPORT_FILE = "quality_report.json"
MANIFEST_FILE = "manifest.json"
_DIGESTS = ("match_sha256", "telemetry_sha256", "manifest_sha256")


class SnapshotError(Exception):
    """The snapshot was not published."""


@dataclass(frozen=True)
class SnapshotResult:
    snapshot_id: str
    path: Path
    manifest: dict
    report: dict
    reused: bool  # an identical snapshot was already there


def table_path(snapshot_path, table):
    if table not in SCHEMAS:
        raise ValueError("unknown table " + table)
    return Path(snapshot_path) / "silver" / (table + ".jsonl")


def read_table(snapshot_path, table):
    """Yield the rows of a published table in file order."""
    with open(table_path(snapshot_path, table), encoding="utf-8") as file:
        for line in file:
            yield json.loads(line)


def normalize_snapshot(data_root, output_root, keys=None, *, run_id=None):
    """Normalize Bronze pairs into output_root/{snapshot_id}/.

    keys is an iterable of (shard, match_id), by default every manifest under
    data_root. A pair that fails is listed in rejects with a null event_index
    and does not stop the others. The snapshot ID depends on the input bytes,
    versions, configuration and run_id only. Raises SnapshotError if nothing
    could be published and ValueError for bad arguments.
    """
    output_root = _check_output(data_root, output_root)
    unsafe = 0
    if keys is None:
        keys, unsafe = list_keys(data_root)
    keys = sorted({(shard, match_id) for shard, match_id in keys})
    if not keys:
        raise SnapshotError(
            f"no matches to normalize, {unsafe} unsafe names ignored")
    if run_id is not None and not safe_component(run_id):
        raise ValueError("run_id must match [A-Za-z0-9_-]+")
    for key in keys:
        if not all(safe_component(part) for part in key):
            raise ValueError("shard and match_id must match [A-Za-z0-9_-]+")

    # Freeze the input first, because every row carries the snapshot ID.
    entries = [_inspect(data_root, *key)[0] for key in keys]
    identity = dump_json([SCHEMA_VERSION, TRANSFORM_VERSION, CONFIG, run_id,
                          unsafe, entries])
    snapshot_id = "s1-" + hashlib.sha256(identity.encode()).hexdigest()[:32]

    output_root.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=output_root))
    try:
        manifest, report = _write(
            staging, data_root, snapshot_id, entries, run_id, unsafe)
        target = output_root / snapshot_id
        reused = _publish(staging, target)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return SnapshotResult(snapshot_id, target, manifest, report, reused)


def _check_output(data_root, output_root):
    output = Path(output_root).resolve()
    for directory in (output, *output.parents):
        if (directory / ".git").exists():
            raise ValueError("output must be outside any Git work tree")
    bronze = (Path(data_root) / "bronze").resolve()
    if output == bronze or bronze in output.parents:
        raise ValueError("output must not be inside Bronze")
    return output


def _inspect(data_root, shard, match_id):
    """Return (manifest entry, pair or None)."""
    entry = {
        "shard": shard,
        "match_id": match_id,
        "source_type": source_type(shard),
        "manifest_path": bronze_path("manifests", shard, match_id),
        "match_path": bronze_path("matches", shard, match_id),
        "telemetry_path": bronze_path("telemetry", shard, match_id),
        "status": "normalized",
        "stage": None,
        "reason": None,
    }
    entry.update(dict.fromkeys(_DIGESTS))
    try:
        pair = load_pair(data_root, shard, match_id)
    except PairError as error:
        entry.update(status="failed", stage=error.stage, reason=error.reason)
        return entry, None
    entry.update((name, getattr(pair, name)) for name in _DIGESTS)
    return entry, pair


def _write(staging, data_root, snapshot_id, frozen, run_id, unsafe):
    (staging / "silver").mkdir()
    report = ReportBuilder()
    entries = []
    files = {}
    try:
        for table in SCHEMAS:
            files[table] = _HashedFile(table_path(staging, table))
        for before in frozen:
            shard, match_id = before["shard"], before["match_id"]
            entry, pair = _inspect(data_root, shard, match_id)
            if entry != before:
                raise SnapshotError("Bronze changed while it was being read")
            tables = _normalize(entry, pair, snapshot_id, report)
            check_tables(tables)
            for table, rows in tables.items():
                for row in rows:
                    files[table].line(dump_json(row))
            entries.append(entry)
    finally:
        for file in files.values():
            file.close()

    outputs = {
        f"silver/{table}.jsonl": file.summary() for table, file in files.items()
    }
    summary = report.build(snapshot_id)
    outputs[REPORT_FILE] = _write_json(staging / REPORT_FILE, summary)
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "snapshot_id": snapshot_id,
        "transform_version": TRANSFORM_VERSION,
        "config": CONFIG,
        "run_id": run_id,
        "ignored_unsafe_names": unsafe,
        "matches": entries,
        "outputs": outputs,
    }
    _write_json(staging / MANIFEST_FILE, manifest)
    return manifest, summary


def _normalize(entry, pair, snapshot_id, report):
    """Tables of one match. Marks entry as failed if it has no Silver rows."""
    shard, match_id = entry["shard"], entry["match_id"]
    if pair is not None:
        try:
            result = normalize_match(
                pair.match_bytes, pair.telemetry_bytes,
                shard=shard, match_id=match_id, snapshot_id=snapshot_id)
            report.add(result.facts)
            return result.tables
        except PairError as error:
            entry.update(status="failed", stage=error.stage, reason=error.reason)
    stage, reason = entry["stage"], entry["reason"]
    report.fail(shard, stage, reason)
    base = lineage(shard, match_id, snapshot_id)
    return {
        "rejects": [make_row("rejects", base, stage=stage, reason=reason,
                             raw_path=entry[stage + "_path"])],
        "quality": [make_row("quality", base, feature="pair", event_type="*",
                             eligible=False, reason=reason, input_count=1,
                             accepted_count=0, rejected_count=1)],
    }


def check_tables(tables):
    """Raise SnapshotError if a primary key repeats within one match."""
    for table, rows in tables.items():
        key = PRIMARY_KEYS[table]
        if len({tuple(row[name] for name in key) for row in rows}) != len(rows):
            raise SnapshotError("duplicate primary key in " + table)


class _HashedFile:
    """Text file that counts lines and hashes what it writes."""

    def __init__(self, path):
        self.file = open(path, "wb")
        self.hash = hashlib.sha256()
        self.bytes = 0
        self.rows = 0

    def line(self, text):
        data = text.encode("ascii") + b"\n"
        self.file.write(data)
        self.hash.update(data)
        self.bytes += len(data)
        self.rows += 1

    def close(self):
        if not self.file.closed:
            try:
                self.file.flush()
                os.fsync(self.file.fileno())
            finally:
                self.file.close()

    def summary(self):
        return {"rows": self.rows, "bytes": self.bytes,
                "sha256": self.hash.hexdigest()}


def _write_json(path, value):
    file = _HashedFile(path)
    try:
        file.line(dump_json(value))
    finally:
        file.close()
    return file.summary()


def _publish(staging, target):
    """Rename staging to target. An existing target is compared, never changed."""
    if not os.path.lexists(target):
        try:
            os.rename(staging, target)
        except OSError:
            if not os.path.lexists(target):
                raise
        else:
            _sync_directory(target.parent)
            return False
    if _digests(staging) != _digests(target):
        raise SnapshotError("a different snapshot with this ID already exists")
    return True


def _digests(root):
    """Digest of every file. Opens nothing unless the whole tree is plain."""
    if not stat.S_ISDIR(os.lstat(root).st_mode):
        raise SnapshotError("snapshot path is not a regular directory")
    files = []
    for path in sorted(root.rglob("*")):  # does not descend into symlinks
        mode = os.lstat(path).st_mode
        if stat.S_ISREG(mode):
            files.append(path)
        elif not stat.S_ISDIR(mode):
            raise SnapshotError("snapshot contains a symlink or special file")
    found = {}
    for path in files:
        digest = hashlib.sha256()
        with open(path, "rb") as file:
            for chunk in iter(lambda: file.read(1 << 20), b""):
                digest.update(chunk)
        found[path.relative_to(root).as_posix()] = digest.hexdigest()
    return found


def _sync_directory(path):
    if os.name == "nt":
        return  # directories cannot be synced there
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
