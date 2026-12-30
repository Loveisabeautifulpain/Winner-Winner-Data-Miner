"""Volume, source velocity and variety of Bronze and its tables, and extra load.

The results hold counts, sizes, event types and field names, never field values.
"""

import hashlib
import json
from collections import Counter
from pathlib import Path

from benchmarks.repeat import BenchmarkError, percentile
from pipelines.normalize import PairError, load_pair, read_table
from pipelines.normalize.bronze import bronze_path, list_keys, safe_component
from pipelines.normalize.contract import KNOWN_EVENTS, UNKNOWN
from pipelines.normalize.values import mapping, parse_instant, parse_json

DOMAINS = ("match_metadata", "participant", "team", "combat", "position", "zone",
           "equipment", "inventory", "vehicle", "tournament", "other")
_COMBAT = frozenset({"LogPlayerAttack", "LogPlayerTakeDamage", "LogPlayerMakeGroggy",
                     "LogPlayerRevive", "LogPlayerKillV2"})
_EQUIPMENT = frozenset({"LogItemEquip", "LogItemUnequip", "LogItemAttach",
                        "LogItemDetach"})


def _keys(data_root, keys):
    return sorted(set(list_keys(data_root)[0] if keys is None else keys))


# Extra load

def replicate(data_root, output_root, copies, namespace):
    """Copy every valid pair `copies` times under match IDs of a namespace.

    Returns {"namespace", "copies", "matches", "skipped"}. The new ID is
    {namespace}-{copy}-{match_id}, and output_root must be another data root, so a
    copy is never taken for a source match. Telemetry keeps its bytes. Accounts,
    times, maps and teams therefore repeat: this load measures size, not variety.
    """
    if type(copies) is not int or copies < 1:
        raise ValueError("copies must be a positive integer")
    if not safe_component(namespace):
        raise ValueError("namespace must match [A-Za-z0-9_-]+")
    source, output = Path(data_root).resolve(), Path(output_root).resolve()
    if output == source or source in output.parents or output in source.parents:
        raise ValueError("the load needs a data root of its own")
    if any((path / ".git").exists() for path in (output, *output.parents)):
        raise ValueError("the load must be outside any Git work tree")
    if (output / "bronze").exists():
        raise ValueError("the data root of the load is not empty")
    written = skipped = 0
    for shard, match_id in _keys(source, None):
        try:
            pair = load_pair(source, shard, match_id)
        except PairError:
            skipped += 1
            continue
        manifest = json.loads(
            (source / bronze_path("manifests", shard, match_id)).read_bytes())
        document = parse_json(pair.match_bytes)
        for copy in range(copies):
            name = f"{namespace}-{copy}-{match_id}"
            document["data"]["id"] = name
            match = json.dumps(document).encode()
            changed = {**manifest, "match_id": name, "match_bytes": len(match),
                       "match_sha256": hashlib.sha256(match).hexdigest()}
            for kind, data in (("matches", match),
                               ("telemetry", pair.telemetry_bytes),
                               ("manifests", json.dumps(changed).encode())):
                path = output / bronze_path(kind, shard, name)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(data)
            written += 1
    if not written:
        raise BenchmarkError("no valid pair to copy")
    return {"namespace": namespace, "copies": copies, "matches": written,
            "skipped": skipped}


# Volume

def bronze_volume(data_root, keys=None):
    """Distinct matches, raw events and JSON bytes of the pairs that verify.

    inputs is {(shard, match_id): raw events}. files is {sha256: bytes}, so a file
    that two pairs or two snapshots share is there once.
    """
    inputs, files, failed = {}, {}, 0
    sizes = Counter(match=0, telemetry=0)
    for key in _keys(data_root, keys):
        try:
            pair = load_pair(data_root, *key)
            events = parse_json(pair.telemetry_bytes)
        except (PairError, ValueError):
            failed += 1
            continue
        if not isinstance(events, list):
            failed += 1
            continue
        inputs[key] = len(events)
        for name, data, digest in (
                ("match", pair.match_bytes, pair.match_sha256),
                ("telemetry", pair.telemetry_bytes, pair.telemetry_sha256)):
            sizes[name] += len(data)
            files[digest] = len(data)
    return {"matches": len(inputs), "failed": failed, "events": sum(inputs.values()),
            "json_bytes": dict(sizes), "unique_bytes": sum(files.values()),
            "inputs": inputs, "files": files}


def batch_volume(manifest):
    """Parquet bytes and files by layer of a batch of pipelines.spark.

    json_over_parquet divides the Silver JSONL of the reference by the Silver
    Parquet, which hold the same rows.
    """
    layers = {}
    for name, entry in manifest["files"].items():
        layers.setdefault(name.split("/")[0], []).append(entry["bytes"])
    found = {layer: {"bytes": sum(sizes), "files": len(sizes),
                     "median_file_bytes": percentile(sizes, 50)}
             for layer, sizes in sorted(layers.items())}
    silver = found.get("silver", {}).get("bytes")
    return {"layers": found, "silver_json_bytes": manifest["reference_json_bytes"],
            "json_over_parquet": manifest["reference_json_bytes"] / silver
            if silver else None}


def volume_report(bronze, manifest):
    """Volume of one size without match IDs: Bronze JSON, then Parquet by layer.

    bronze is from bronze_volume and manifest from a batch of the same data. tables
    has rows, digest, files and bytes, so that the measured content can be checked
    after the files are gone.
    """
    return {
        "scope": {"bronze": "verified pairs, uncompressed JSON",
                  "silver": "Parquet and reference JSONL of the same rows",
                  "gold": "Parquet"},
        "snapshot_id": manifest["snapshot_id"], "codec": manifest["codec"],
        "layout": manifest["layout"],
        "bronze": {name: bronze[name] for name in (
            "matches", "failed", "events", "json_bytes", "unique_bytes")},
        "parquet": batch_volume(manifest),
        "tables": {table: {name: entry[name] for name in (
            "rows", "digest", "files", "bytes")}
            for table, entry in sorted(manifest["tables"].items())}}


def growth(previous, current, days):
    """New bytes between two {sha256: bytes}, without the files they share."""
    if not days > 0:
        raise ValueError("days must be positive")
    added = sum(size for digest, size in current.items() if digest not in previous)
    shared = sum(size for digest, size in current.items() if digest in previous)
    return {"added_bytes": added, "shared_bytes": shared, "days": days,
            "bytes_per_day": added / days}


# Velocity of the source

def source_rate(matches, events):
    """Events per UTC second of the source, from Silver rows.

    Only matches with a valid start and end count, from the second of the start to
    the second of the end, empty seconds included. histogram is {events in a second:
    number of seconds}. The time of matches is added up, not merged.
    """
    bounds, skipped = {}, 0
    for row in matches:
        start, end = parse_instant(row["start_at"]), parse_instant(row["end_at"])
        if start is None or end is None or end.order <= start.order:
            skipped += 1
        else:
            bounds[row["shard"], row["match_id"]] = start, end
    seconds, outside = Counter(), 0
    for row in events:
        key = row["shard"], row["match_id"]
        if key not in bounds:
            continue
        at, (start, end) = parse_instant(row["event_at"]), bounds[key]
        if at is None or not start.order <= at.order <= end.order:
            outside += 1
        else:
            seconds[key, at.seconds] += 1
    total = sum(end.seconds - start.seconds + 1 for start, end in bounds.values())
    histogram = Counter(seconds.values())
    histogram[0] = total - len(seconds)
    return {
        "matches": len(bounds), "matches_without_bounds": skipped, "seconds": total,
        "empty_seconds": histogram[0], "events": sum(seconds.values()),
        "events_outside": outside,
        "histogram": {n: histogram[n] for n in sorted(histogram) if histogram[n]},
        "p50": _weighted(histogram, total, 50), "p95": _weighted(histogram, total, 95),
        "max": max(seconds.values(), default=0) if total else None}


def _weighted(histogram, total, q):
    """Nearest rank in a histogram, None without observations."""
    seen = 0
    for value in sorted(histogram):
        seen += histogram[value]
        if total and seen * 100 >= q * total:
            return value
    return None


# Variety

def domain_of(event_type):
    if event_type in _COMBAT:
        return "combat"
    if event_type == "LogPlayerPosition":
        return "position"
    if event_type in ("LogGameStatePeriodic", "LogPhaseChange"):
        return "zone"
    if event_type in _EQUIPMENT:
        return "equipment"
    if event_type.startswith("LogItem"):
        return "inventory"
    if event_type.startswith(("LogVehicle", "LogWheel")):
        return "vehicle"
    return "other"


def variety(data_root, keys=None):
    """Schemas, types, nulls and unknown values by domain of the raw JSON.

    A schema is a distinct set of field paths. Lists add "[]" to a path. present
    counts rows with the field, null and unknown the values. A domain without rows
    has the reason no_rows: nothing was observed, which is not a coverage of 0.
    """
    rows = {name: [] for name in DOMAINS}
    types, failed = Counter(), 0
    for shard, match_id in _keys(data_root, keys):
        try:
            pair = load_pair(data_root, shard, match_id)
            document = mapping(parse_json(pair.match_bytes))
            events = parse_json(pair.telemetry_bytes)
        except (PairError, ValueError):
            failed += 1
            continue
        attributes = mapping(mapping(document.get("data")).get("attributes"))
        rows["match_metadata"].append(attributes)
        if shard == "tournament":
            rows["tournament"].append(attributes)
        included = document.get("included")
        for item in included if isinstance(included, list) else ():
            name = {"participant": "participant", "roster": "team"}.get(
                mapping(item).get("type"))
            if name:
                rows[name].append(mapping(mapping(item.get("attributes")).get("stats")))
        for item in events if isinstance(events, list) else ():
            kind = mapping(item).get("_T")
            kind = kind if isinstance(kind, str) else UNKNOWN
            types[kind] += 1
            rows[domain_of(kind)].append(mapping(item))
    known = sum(n for kind, n in types.items() if kind in KNOWN_EVENTS)
    return {"failed": failed, "event_types": dict(sorted(types.items())),
            "known_events": known, "unknown_events": sum(types.values()) - known,
            "domains": {name: _domain(items) for name, items in rows.items()}}


def _domain(items):
    if not items:
        return {"rows": 0, "reason": "no_rows"}
    fields, schemas = {}, set()
    for item in items:
        paths = set()
        for path, value in _flatten(item, ""):
            entry = fields.setdefault(path, {
                "present": 0, "types": Counter(), "null": 0, "unknown": 0})
            entry["present"] += path not in paths
            paths.add(path)
            entry["types"][_type(value)] += 1
            entry["null"] += value is None
            entry["unknown"] += isinstance(value, str) \
                and value.strip().lower() in ("", UNKNOWN)
        schemas.add(frozenset(paths))
    return {"rows": len(items), "schemas": len(schemas), "fields": {
        path: {**entry, "types": dict(sorted(entry["types"].items()))}
        for path, entry in sorted(fields.items())}}


def _flatten(value, path):
    if isinstance(value, dict):
        if path:
            yield path, value
        for name, item in value.items():
            yield from _flatten(item, f"{path}.{name}" if path else name)
    elif isinstance(value, list):
        yield path, value
        for item in value:
            yield from _flatten(item, path + "[]")
    else:
        yield path, value


def _type(value):
    return {type(None): "null", bool: "bool", int: "int", float: "float",
            str: "string", list: "array", dict: "object"}[type(value)]


def coverage(snapshot_path):
    """Coverage of every feature by mode, and of participant fields by mode and kind.

    Feature counts come from the groups of quality_report.json, which also count the
    events of matches that never carry a role. bot_signal is unknown_only while no
    participant has a verified kind: the strata of bots are then not measured.
    """
    report = json.loads((Path(snapshot_path) / "quality_report.json").read_bytes())
    found = {}
    for group in report["groups"]:
        for row in group["coverage"]:
            total = found.setdefault(
                (group["mode"], row["feature"], row["event_type"]), Counter())
            total["input"] += row["input_count"]
            total["accepted"] += row["accepted_count"]
    modes = {(row["shard"], row["match_id"]): row["mode"] or UNKNOWN
             for row in read_table(snapshot_path, "matches")}
    people = {}
    for row in read_table(snapshot_path, "participants"):
        total = people.setdefault(
            (modes[row["shard"], row["match_id"]], row["kind"]), Counter())
        total["rows"] += 1
        for name in ("player_key", "team_id", "survival_s"):
            total[name] += row[name] is not None
    return {
        "features": [
            {"mode": mode, "feature": feature, "event_type": event_type,
             "input": n["input"], "accepted": n["accepted"],
             "rate": n["accepted"] / n["input"] if n["input"] else None}
            for (mode, feature, event_type), n in sorted(found.items())],
        "participants": [
            {"mode": mode, "kind": kind, "rows": n["rows"],
             **{name: n[name] for name in ("player_key", "team_id", "survival_s")}}
            for (mode, kind), n in sorted(people.items())],
        "bot_signal": "known" if any(kind != UNKNOWN for _, kind in people)
        else "unknown_only"}
