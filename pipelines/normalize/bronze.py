"""Read-only access to the Bronze pairs of the collector.

They are files below a data root, or S3 objects with the same names if
WWDM_STORAGE_BACKEND=s3. data_root is not used then.
"""

import hashlib
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path

from pipelines import storage
from pipelines.normalize.contract import PairError
from pipelines.normalize.values import parse_instant, parse_json

_COMPONENT = re.compile(r"[A-Za-z0-9_-]+")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_GO_ZERO_TIME = "0001-01-01T00:00:00"


@dataclass(frozen=True)
class Pair:
    """Bytes of a complete pair that match its manifest."""

    shard: str
    match_id: str
    match_bytes: bytes
    telemetry_bytes: bytes
    match_sha256: str
    telemetry_sha256: str
    manifest_sha256: str


def safe_component(value):
    """Same rule as discovery.ValidateComponent."""
    return isinstance(value, str) and _COMPONENT.fullmatch(value) is not None


def bronze_path(kind, shard, match_id):
    """Path relative to the data root, with forward slashes."""
    return f"bronze/{kind}/{shard}/{match_id}.json"


def list_keys(data_root):
    """Return (sorted keys that have a manifest file, number of unsafe names).

    A symlink below the data root counts as one unsafe name and is not opened.
    """
    if storage.uses_s3():
        return _list_objects()
    keys = []
    unsafe = 0
    root = Path(data_root)
    for part in ("bronze", "manifests"):
        root = root / part
        try:
            mode = os.lstat(root).st_mode
        except FileNotFoundError:
            return keys, unsafe
        if not stat.S_ISDIR(mode):
            return keys, 1
    for shard in root.iterdir():
        mode = os.lstat(shard).st_mode
        if stat.S_ISLNK(mode):
            unsafe += 1
            continue
        if not stat.S_ISDIR(mode):
            continue
        for path in shard.iterdir():
            if path.suffix != ".json":
                continue  # staged files of the collector
            if safe_component(shard.name) and safe_component(path.stem):
                keys.append((shard.name, path.stem))
            else:
                unsafe += 1
    return sorted(keys), unsafe


def _list_objects():
    keys = []
    unsafe = 0
    for name in storage.names("bronze/manifests"):
        if not name.endswith(".json"):
            continue
        shard, _, match_id = name[:-len(".json")].partition("/")
        if safe_component(shard) and safe_component(match_id):
            keys.append((shard, match_id))
        else:
            unsafe += 1
    return sorted(keys), unsafe


def validate_manifest(document, shard, match_id):
    """Report whether document is a complete v1 manifest of this match."""
    if not isinstance(document, dict):
        return False
    for name in ("schema_version", "match_bytes", "telemetry_bytes"):
        if type(document.get(name)) is not int:
            return False
    fetched = parse_instant(document.get("fetched_at"))
    if fetched is None or fetched.text.startswith(_GO_ZERO_TIME):
        return False
    for name in ("match_sha256", "telemetry_sha256"):
        value = document.get(name)
        if not isinstance(value, str) or not _SHA256.fullmatch(value):
            return False
    return (
        document["schema_version"] == 1
        and document.get("status") == "complete"
        and document.get("telemetry_verification") == "asset_link"
        and document.get("shard") == shard
        and document.get("match_id") == match_id
        and document["match_bytes"] > 0
        and document["telemetry_bytes"] > 0
    )


def load_pair(data_root, shard, match_id):
    """Read a pair and verify it against its manifest.

    Raises PairError with stage manifest, match or telemetry, and ValueError if
    the key is not safe to use in a path.
    """
    if not safe_component(shard) or not safe_component(match_id):
        raise ValueError("shard and match_id must match [A-Za-z0-9_-]+")
    raw = _read(data_root, "manifests", shard, match_id, "manifest")
    try:
        document = parse_json(raw)
    except ValueError:
        raise PairError("manifest", "manifest_invalid") from None
    if not validate_manifest(document, shard, match_id):
        raise PairError("manifest", "manifest_invalid")
    parts = {}
    for kind, stage in (("matches", "match"), ("telemetry", "telemetry")):
        data = _read(data_root, kind, shard, match_id, stage)
        if (len(data) != document[stage + "_bytes"]
                or hashlib.sha256(data).hexdigest() != document[stage + "_sha256"]):
            raise PairError(stage, stage + "_checksum_mismatch")
        parts[stage] = data
    return Pair(
        shard=shard,
        match_id=match_id,
        match_bytes=parts["match"],
        telemetry_bytes=parts["telemetry"],
        match_sha256=document["match_sha256"],
        telemetry_sha256=document["telemetry_sha256"],
        manifest_sha256=hashlib.sha256(raw).hexdigest(),
    )


def _read(data_root, kind, shard, match_id, stage):
    """Read a regular file without following symlinks below the data root.

    With S3 a failed request raises StorageError, which ends the run. It must not
    look like a bad pair, because those are left out of Silver.
    """
    if storage.uses_s3():
        data = storage.read(bronze_path(kind, shard, match_id))
        if data is None:
            raise PairError(stage, stage + "_missing")
        return data
    path = Path(data_root)
    try:
        for part in ("bronze", kind, shard):
            path = path / part
            if not stat.S_ISDIR(os.lstat(path).st_mode):
                raise PairError(stage, stage + "_not_regular")
        path = path / (match_id + ".json")
        if not stat.S_ISREG(os.lstat(path).st_mode):
            raise PairError(stage, stage + "_not_regular")
        return path.read_bytes()
    except FileNotFoundError:
        raise PairError(stage, stage + "_missing") from None
    except OSError:
        raise PairError(stage, stage + "_unreadable") from None
