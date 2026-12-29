"""Roster, map and mode of a revision, from the manifest of its snapshot."""

from dataclasses import dataclass
from pathlib import Path

from pipelines.normalize import PairError, load_pair, normalize_match
from pipelines.normalize.values import dump_json, mapping, parse_json


@dataclass(frozen=True)
class Metadata:
    """reason says why the match document is not available, else None."""

    reason: str = None
    document: bytes = None
    map: str = None
    mode: str = None
    roster_valid: bool = False
    players: tuple = ()  # (player_key or None, team_id)


def load_manifest(manifest_dir, snapshot_id):
    """Entries of manifest_dir/{snapshot_id}.json, or None if it is not usable."""
    try:
        raw = (Path(manifest_dir) / (snapshot_id + ".json")).read_bytes()
        document = mapping(parse_json(raw))
    except (OSError, ValueError):
        return None
    entries = document.get("matches")
    if document.get("snapshot_id") != snapshot_id or not isinstance(entries, list):
        return None
    return [mapping(entry) for entry in entries]


def frozen_match(entry):
    """(shard, match_id, revision) that a manifest entry pins."""
    return (entry.get("shard"), entry.get("match_id"),
            f"{entry.get('match_sha256')}.{entry.get('telemetry_sha256')}")


def contradiction(entries, shard, match_id, revision, source=None):
    """Why a record contradicts the entries of its known manifest, or None.

    source is (source_type, tournament_id) of an event, None for a control. An
    entry without source_type is no evidence of a tournament.
    """
    found = [entry for entry in entries
             if frozen_match(entry)[:2] == (shard, match_id)]
    if {frozen_match(entry)[2] for entry in found} != {revision}:
        return "revision_conflict"
    if source is not None and any(
            source != (entry.get("source_type", "steam"), entry.get("tournament_id"))
            for entry in found):
        return "source_conflict"
    return None


def load_metadata(data_root, entries, shard, match_id, revision):
    """Load the match document of a revision and verify every checksum.

    entries is None without a manifest. Otherwise contradiction() was None.
    """
    if entries is None:
        return Metadata("manifest_unavailable")
    try:
        pair = load_pair(data_root, shard, match_id)
        if f"{pair.match_sha256}.{pair.telemetry_sha256}" != revision:
            return Metadata("revision_mismatch")
        tables = normalize_match(pair.match_bytes, b"[]", shard=shard,
                                 match_id=match_id, snapshot_id="").tables
    except PairError as error:
        return Metadata(error.reason)
    match = tables["matches"][0]
    return Metadata(
        document=pair.match_bytes, map=_storable(match["map"]),
        mode=_storable(match["mode"]), roster_valid=match["roster_valid"],
        players=tuple((row["player_key"], row["team_id"])
                      for row in tables["participants"]))


def placeholder(match_id):
    """Match document without roster, so events can still be normalized."""
    return dump_json({"data": {"type": "match", "id": match_id}}).encode()


def _storable(value):
    return value and value.encode("utf-8", "replace").decode()
