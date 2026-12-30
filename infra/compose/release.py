"""Release manifest and checksum gates (TASK-015). Standard library only.

describe(root) -> {"files", "bytes", "sha256"}
    One digest over the path, size and SHA-256 of every file below root. It names no
    file, so it can be kept in Git for a snapshot that stays outside.
preflight(root, expected)
    Run before any job reads root. Raises ReleaseError if root is inside a Git work
    tree or differs from expected.
check_batch(path, data)
    data is the section "data" of a release manifest. Raises ReleaseError unless
    manifest.json of the batch has the SHA-256, snapshot ID, batch ID and reference
    checksum in data. The Parquet files are checked by preflight or load_batch.
validate(manifest) -> [blocker]
    Raises ReleaseError if a field is missing, malformed or holds a secret. An empty
    list means that all mandatory evidence is there. A value that is not known is
    {"status": "NOT RUN", "reason": ...}, which is valid but blocks the release.
    runtime.versions needs every component of VERSIONS, or NOT RUN in its place.

    python3 -m infra.compose.release check MANIFEST
    python3 -m infra.compose.release preflight MANIFEST --data-root D [--batch B]

Exit codes: 0 good, 1 the release is blocked, 2 invalid input or checksum.
"""

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path

SCHEMA_VERSION = 1
PASS, FAIL, NOT_RUN = "PASS", "FAIL", "NOT RUN"
FIELDS = {
    "release": ("commit_sha", "planned_tag"),
    "data": ("snapshot_id", "reference_manifest_sha256", "batch_id",
             "batch_manifest_sha256", "bronze", "batch"),
    "schemas": ("bronze", "silver", "gold", "stream", "serving",
                "postgresql_migration"),
    "runtime": ("images", "versions", "python_lock_sha256", "runtime_lock_sha256",
                "transitive_packages"),
    "compatibility": ("spark_kafka", "spark_restart", "postgresql",
                      "compose_services"),
    "benchmark": ("command", "report", "results"),
    "expected_totals": ("path", "sha256"),
    "rollback": ("previous_snapshot_id", "previous_batch_id", "procedure"),
    "evidence": ("AC1", "AC2", "AC3", "AC4", "regression", "qa"),
}
# Values never belong in a manifest, only what an operator has to set.
CONFIGURATION = (
    {"name": "WWDM_PG_DSN", "required": True, "secret": True,
     "purpose": "PostgreSQL of the serving layer"},
    {"name": "WWDM_PG_PASSWORD", "required": True, "secret": True,
     "purpose": "infra/compose/postgres.yaml, set in the shell"},
    {"name": "WWDM_KAFKA", "required": True, "secret": False,
     "purpose": "host:port of the broker"},
    {"name": "WWDM_UID", "required": False, "secret": False,
     "purpose": "user of the offline containers, default 1000"},
    {"name": "WWDM_GID", "required": False, "secret": False,
     "purpose": "group of the offline containers, default 1000"},
    {"name": "PUBG_API_KEY", "required": False, "secret": True,
     "purpose": "live collection only, never needed offline"},
)
_SHA256 = re.compile(r"[0-9a-f]{64}")
_VERSION = re.compile(r"\d+([.+_-]\w+)*")
# The matrix that docs/architecture/decisions.md asks for, as paths in
# runtime.versions. The jars are the Kafka connector, psycopg is the database driver.
VERSIONS = {
    **{(name,): _VERSION for name in (
        "python", "java", "scala", "spark", "kafka_broker", "kafka_clients",
        "postgresql")},
    ("packages", "psycopg"): _VERSION,
    **{("jars", name): _SHA256 for name in (
        "sql-kafka.jar", "token-provider.jar", "pool.jar")},
}
_COMMIT = re.compile(r"[0-9a-f]{40}")
_SECRET = re.compile(r"://[^/\s:@]*:[^@\s]+@|password\s*=\s*\S|\beyJ[\w-]+\.", re.I)


class ReleaseError(Exception):
    """Nothing may be published. Holds field names and counts, never data."""


def not_run(reason):
    return {"status": NOT_RUN, "reason": reason}


def load_json(path):
    try:
        return json.loads(Path(path).read_text("utf-8"))
    except (OSError, ValueError) as error:
        raise ReleaseError(f"{Path(path).name} is not readable: "
                           + type(error).__name__) from None


def file_sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as file:
        for chunk in iter(lambda: file.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


# Data

def describe(root):
    root, digest, count, size = Path(root), hashlib.sha256(), 0, 0
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise ReleaseError("the data contains a symlink")
        if path.is_dir():
            continue
        if not path.is_file():
            raise ReleaseError("the data contains a special file")
        length = path.stat().st_size
        name = path.relative_to(root).as_posix()
        digest.update(f"{name}\0{length}\0{file_sha256(path)}\n".encode())
        count, size = count + 1, size + length
    if not count:
        raise ReleaseError("there are no files to check")
    return {"files": count, "bytes": size, "sha256": digest.hexdigest()}


def preflight(root, expected):
    root = Path(root).resolve()
    if any((path / ".git").exists() for path in (root, *root.parents)):
        raise ReleaseError("the data must be outside any Git work tree")
    found = describe(root)
    if found != expected:
        raise ReleaseError("checksum mismatch, stop before running anything")
    return found


def check_batch(path, data):
    try:
        raw = (Path(path) / "manifest.json").read_bytes()
        manifest = json.loads(raw)
    except (OSError, ValueError) as error:
        raise ReleaseError("the batch manifest is not readable: "
                           + type(error).__name__) from None
    if not isinstance(manifest, dict):
        raise ReleaseError("the batch manifest is not an object")
    found = {name: manifest.get(name) for name in (
        "snapshot_id", "batch_id", "reference_manifest_sha256")}
    found["batch_manifest_sha256"] = hashlib.sha256(raw).hexdigest()
    wrong = [name for name, value in found.items()
             if value is None or data.get(name) != value]
    if wrong:
        raise ReleaseError("the batch differs from the release manifest in "
                           + ", ".join(wrong))


# Manifest

def validate(manifest):
    if not isinstance(manifest, dict) \
            or manifest.get("schema_version") != SCHEMA_VERSION:
        raise ReleaseError("unknown schema_version")
    if type(manifest.get("sample")) is not bool:
        raise ReleaseError("sample must be true or false")
    for section, names in FIELDS.items():
        found = manifest.get(section)
        if not isinstance(found, dict):
            raise ReleaseError("missing section " + section)
        missing = [name for name in names if name not in found]
        if missing:
            raise ReleaseError(f"{section} lacks " + ", ".join(missing))
    for section in ("limits", "configuration"):
        if not isinstance(manifest.get(section), list) or not manifest[section]:
            raise ReleaseError(section + " must be a list that is not empty")
    for item in manifest["configuration"]:
        if not isinstance(item, dict) \
                or item.keys() != {"name", "required", "secret", "purpose"}:
            raise ReleaseError("configuration has names and purposes, never values")
    for name in FIELDS["evidence"]:
        item = manifest["evidence"][name]
        if not isinstance(item, dict) or "status" not in item:
            raise ReleaseError(f"evidence.{name} needs a status")
    commit = manifest["release"]["commit_sha"]
    if not isinstance(commit, dict) and not _COMMIT.fullmatch(str(commit)):
        raise ReleaseError("release.commit_sha is not a commit")
    _check_versions(manifest["runtime"]["versions"])
    blockers = ["sample: this manifest only shows the fields"] \
        if manifest["sample"] else []
    for name, value in manifest.items():
        _walk(value, name, blockers)
    return blockers


def _blocked(value):
    """_walk turns it into a blocker, and refuses it without a reason."""
    return isinstance(value, dict) and value.get("status") in (FAIL, NOT_RUN)


def _check_versions(versions):
    for path, pattern in VERSIONS.items():
        value = versions
        for name in path:
            if _blocked(value):
                break
            value = value.get(name) if isinstance(value, dict) else None
        if not _blocked(value) and not (
                isinstance(value, str) and pattern.fullmatch(value)):
            raise ReleaseError(f"runtime.versions.{'.'.join(path)} needs a value, "
                               "or NOT RUN with a reason")


def _walk(value, place, blockers):
    if isinstance(value, dict) and "status" in value:
        status = value["status"]
        needed = "source" if status == PASS else "reason"
        if status not in (PASS, FAIL, NOT_RUN) or not value.get(needed):
            raise ReleaseError(f"{place} needs a known status with a {needed}")
        if status != PASS:
            blockers.append(f"{place}: {status}, {value['reason']}")
    if isinstance(value, (dict, list)):
        if not value:
            raise ReleaseError(place + " is empty")
        items = value.items() if isinstance(value, dict) else enumerate(value)
        for name, item in items:
            _walk(item, f"{place}.{name}", blockers)
    elif value is None or value == "":
        raise ReleaseError(place + " is empty, use NOT RUN with a reason")
    elif isinstance(value, str):
        if _SECRET.search(value):
            raise ReleaseError(place + " looks like a secret")
        if place.endswith("sha256") and not _SHA256.fullmatch(value):
            raise ReleaseError(place + " is not a SHA-256")


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python3 -m infra.compose.release")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("check", "preflight"):
        commands.add_parser(name).add_argument("manifest")
    commands.choices["preflight"].add_argument("--data-root", required=True)
    commands.choices["preflight"].add_argument("--batch")
    args = parser.parse_args(argv)
    try:
        manifest = load_json(args.manifest)
        blockers = validate(manifest)
        if args.command == "preflight":
            for name, root in (("bronze", args.data_root), ("batch", args.batch)):
                if root is not None:
                    preflight(root, manifest["data"][name])
                    if name == "batch":
                        check_batch(root, manifest["data"])
                    print("checksum ok:", name)
            return 0
    except ReleaseError as error:
        print("invalid:", error, file=sys.stderr)
        return 2
    for blocker in blockers:
        print("blocked:", blocker)
    print("release blocked" if blockers else "all mandatory evidence is present")
    return 1 if blockers else 0


if __name__ == "__main__":
    sys.exit(main())
