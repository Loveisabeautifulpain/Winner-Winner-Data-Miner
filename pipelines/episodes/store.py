"""Run the detector on a TASK-006 snapshot and publish the result as JSONL."""

import hashlib
import json
import shutil
import tempfile
from collections import Counter
from dataclasses import dataclass
from itertools import groupby
from pathlib import Path

from pipelines.episodes.contract import (
    DETECTOR_VERSION,
    MATCH_COLUMNS,
    EpisodeError,
    RuleConfig,
)
from pipelines.episodes.groups import aggregate
from pipelines.episodes.rule import DAMAGE_EVENT, detect_match
# The same atomic publication and hashing as the snapshot that is read here.
from pipelines.normalize import snapshot as files
from pipelines.normalize.values import dump_json

_INPUTS = ("matches", "events", "quality")
_OUTPUTS = ("episodes", "episode_statistics")


@dataclass(frozen=True)
class EpisodeRun:
    run_id: str
    path: Path
    manifest: dict
    episodes: list
    statistics: list
    reused: bool  # an identical run was already there


def detect_snapshot(snapshot_path, output_root, config=RuleConfig()):
    """Publish output_root/{run_id}/ with episodes, episode_statistics and manifest.

    Raises EpisodeError if the snapshot is unreadable or changed, and ValueError
    for bad arguments. The run ID depends on the snapshot and the config only.
    """
    snapshot = Path(snapshot_path).resolve()
    output = files._check_output(snapshot, output_root)
    if output == snapshot or snapshot in output.parents:
        raise ValueError("output must not be inside the snapshot")
    source, digest = open_snapshot(snapshot)
    matches = load_matches(snapshot)
    episodes, counts = _detect(snapshot, matches, config)
    counts["matches_failed"] += sum(
        entry["status"] == "failed" for entry in source["matches"])
    tables = {"episodes": episodes,
              "episode_statistics": aggregate(episodes, matches)}
    identity = dump_json([DETECTOR_VERSION, source["snapshot_id"], digest,
                          config.describe()])
    run_id = "r1-" + hashlib.sha256(identity.encode()).hexdigest()[:32]

    output.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=output))
    try:
        manifest = {
            "detector_version": DETECTOR_VERSION,
            "run_id": run_id,
            "snapshot_id": source["snapshot_id"],
            "snapshot_manifest_sha256": digest,
            "config": config.describe(),
            "counts": positive(counts),
            "outputs": {table + ".jsonl": _write(staging / (table + ".jsonl"), rows)
                        for table, rows in tables.items()},
        }
        _write(staging / "manifest.json", [manifest])
        try:
            reused = files._publish(staging, output / run_id)
        except files.SnapshotError as error:
            raise EpisodeError(str(error)) from None
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return EpisodeRun(run_id, output / run_id, manifest, episodes,
                      tables["episode_statistics"], reused)


def load_run(path):
    """Read a published run whose files agree with its manifest."""
    path = Path(path).resolve()
    try:
        manifest = json.loads((path / "manifest.json").read_text("ascii"))
        tables = []
        for table in _OUTPUTS:
            name = table + ".jsonl"
            raw = (path / name).read_bytes()
            if hashlib.sha256(raw).hexdigest() != manifest["outputs"][name]["sha256"]:
                raise EpisodeError("run checksum mismatch in " + table)
            tables.append([json.loads(line) for line in raw.splitlines()])
        return EpisodeRun(manifest["run_id"], path, manifest, *tables, True)
    except (OSError, ValueError, KeyError, TypeError):
        raise EpisodeError("run is not readable") from None


def open_snapshot(path, run=None):
    """(manifest, its SHA-256) of a snapshot whose used tables are unchanged.

    With run, the snapshot must also be the one the run was computed from.
    """
    path = Path(path)
    try:
        raw = (path / "manifest.json").read_bytes()
        manifest = json.loads(raw)
        for table in _INPUTS:
            want = manifest["outputs"][f"silver/{table}.jsonl"]["sha256"]
            if _digest(files.table_path(path, table)) != want:
                raise EpisodeError("snapshot checksum mismatch in " + table)
        manifest["snapshot_id"], manifest["matches"]
    except (OSError, ValueError, KeyError, TypeError):
        raise EpisodeError("snapshot is not readable") from None
    digest = hashlib.sha256(raw).hexdigest()
    if run is not None and run.manifest["snapshot_manifest_sha256"] != digest:
        raise EpisodeError("the run was computed from another snapshot")
    return manifest, digest


def load_matches(snapshot_path):
    """{(shard, match_id): row} with the columns that the rule needs."""
    return {_key(row): {name: row[name] for name in MATCH_COLUMNS}
            for row in files.read_table(snapshot_path, "matches")}


def load_events(snapshot_path, shard, match_id):
    return [row for row in files.read_table(snapshot_path, "events")
            if _key(row) == (shard, match_id)]


def positive(counts):
    """Counts as a sorted dict without zeros, equal for the reference and Spark."""
    return {name: counts[name] for name in sorted(counts) if counts[name]}


def _detect(snapshot, matches, config):
    episodes, counts, seen = [], Counter(), set()
    for key, rows in groupby(files.read_table(snapshot, "events"), key=_key):
        if key in seen or key not in matches:
            raise EpisodeError("events do not follow the matches")
        seen.add(key)
        found, part = detect_match(matches[key], rows, config)
        episodes += found
        counts += part
    for key in matches.keys() - seen:  # no accepted event
        counts += detect_match(matches[key], (), config)[1]
    for row in files.read_table(snapshot, "quality"):
        if (row["feature"], row["event_type"]) == ("event", DAMAGE_EVENT):
            counts["damage_rejected_in_silver"] += row["rejected_count"]
    return episodes, counts


def _key(row):
    return row["shard"], row["match_id"]


def _digest(path):
    digest = hashlib.sha256()
    with open(path, "rb") as file:
        for chunk in iter(lambda: file.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write(path, rows):
    file = files._HashedFile(path)
    try:
        for row in rows:
            file.line(dump_json(row))
    finally:
        file.close()
    return file.summary()
