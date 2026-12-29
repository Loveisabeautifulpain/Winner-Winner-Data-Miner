"""Strict decoding of one Kafka record. Raises Invalid with the reason."""

import hashlib
import json
import re
from dataclasses import dataclass

from pipelines.normalize.bronze import safe_component
from pipelines.normalize.values import (
    Instant,
    dump_json,
    integer,
    number,
    parse_instant,
    parse_json,
    text,
)
from pipelines.stream.contract import (
    CONTROLS,
    INCREMENTAL,
    SCHEMA_VERSION,
    Invalid,
)

ENVELOPE_FIELDS = frozenset((
    "schema_version", "source_type", "shard", "match_id", "tournament_id",
    "event_index", "event_id", "event_type", "payload", "event_time",
    "simulation_id", "simulation_time", "playback_speed", "ingestion_time"))
CONTROL_FIELDS = frozenset((
    "schema_version", "control_type", "simulation_id", "shard", "match_id",
    "truncated", "expected_count", "sent_count", "rejected_count",
    "event_id_sha256"))
_COUNTS = ("expected_count", "sent_count", "rejected_count")
_REVISION = re.compile(r"[0-9a-f]{64}\.[0-9a-f]{64}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
_MAX_INDEX = 2 ** 63 - 1


@dataclass(frozen=True)
class Origin:
    """What the key and the headers say about any record."""

    simulation_id: str  # empty on path A
    shard: str
    match_id: str
    snapshot_id: str
    revision: str


@dataclass(frozen=True)
class Event:
    origin: Origin
    event_index: int
    event_type: str
    at: Instant
    source_type: str
    tournament_id: str
    ingestion_time: str
    element: bytes  # JSON of the source object
    digest: str  # equal for every delivery of the same event


@dataclass(frozen=True)
class Control:
    origin: Origin
    control_type: str
    content: dict


def decode(mode, key, value, headers):
    """Return an Event or a Control. headers is a list of (name, bytes)."""
    try:
        return _decode(mode, key, value, headers)
    except RecursionError:
        raise Invalid("invalid_json") from None


def _decode(mode, key, value, headers):
    if value is None:
        raise Invalid("missing_value")
    try:
        document = parse_json(bytes(value))
    except ValueError:
        raise Invalid("invalid_json") from None
    if not isinstance(document, dict):
        raise Invalid("invalid_schema")
    if integer(document.get("schema_version")) != SCHEMA_VERSION:
        raise Invalid("unsupported_schema_version")
    is_control = "control_type" in document
    if (CONTROL_FIELDS if is_control else ENVELOPE_FIELDS) - document.keys():
        raise Invalid("missing_field")
    origin = _origin(mode, key, document, headers)
    return (_control if is_control else _event)(mode, origin, document)


def _origin(mode, key, document, headers):
    found = {}
    for name in ("snapshot_id", "revision"):
        values = [data for header, data in headers or () if header == name]
        if len(values) != 1 or values[0] is None:
            raise Invalid("invalid_header")
        found[name] = bytes(values[0]).decode("ascii", "replace")
    if (not safe_component(found["snapshot_id"])
            or not _REVISION.fullmatch(found["revision"])):
        raise Invalid("invalid_header")
    shard, match_id = document["shard"], document["match_id"]
    if not safe_component(shard) or not safe_component(match_id):
        raise Invalid("invalid_match_key")
    simulation_id = document["simulation_id"]
    if mode == INCREMENTAL:
        if simulation_id is not None:
            raise Invalid("wrong_path")
    elif not isinstance(simulation_id, str) or not _UUID.fullmatch(simulation_id):
        raise Invalid("wrong_path" if simulation_id is None
                      else "invalid_simulation_id")
    try:
        parts = parse_json(bytes(key or b""))
    except ValueError:
        parts = None
    if parts != [simulation_id, shard, match_id]:
        raise Invalid("key_mismatch")
    return Origin(simulation_id or "", shard, match_id, **found)


def _event(mode, origin, document):
    index = integer(document["event_index"])
    if index is None or not 0 <= index <= _MAX_INDEX:
        raise Invalid("invalid_event_index")
    if document["event_id"] != dump_json([origin.shard, origin.match_id, index]):
        raise Invalid("event_id_mismatch")
    source, tournament = document["source_type"], document["tournament_id"]
    if not (source == "steam" and tournament is None
            or source == "tournament" and safe_component(tournament)) \
            or (source == "steam") != (origin.shard == "steam"):
        raise Invalid("invalid_source")  # the shard rule is that of the publisher
    event_type = text(document["event_type"])
    if event_type is None or not _encodable(event_type):
        raise Invalid("invalid_event_type")
    at = _utc(document["event_time"])
    if at is None:
        raise Invalid("invalid_event_time")
    ingestion = _utc(document["ingestion_time"])
    if ingestion is None:
        raise Invalid("invalid_ingestion_time")
    speed = number(document["playback_speed"])
    if mode == INCREMENTAL:
        if (document["simulation_time"], document["playback_speed"]) != (None, None):
            raise Invalid("wrong_path")
    elif _utc(document["simulation_time"]) is None or speed is None or speed <= 0:
        raise Invalid("invalid_simulation")
    payload = document["payload"]
    if not isinstance(payload, dict):
        raise Invalid("invalid_payload")
    # The payload is the source object, so it must have both fields itself.
    source_time = parse_instant(payload.get("_D"))
    if (payload.get("_T") != event_type or source_time is None
            or source_time.order != at.order):
        raise Invalid("payload_mismatch")
    element = json.dumps({**payload, "_T": event_type, "_D": at.text})
    if "Infinity" in element:
        # A number such as 1e400. Like the batch path, treat it as unusable.
        element = json.dumps(json.loads(element, parse_constant=lambda _: None))
    identity = json.dumps([source, tournament, event_type, *at.order, payload],
                          sort_keys=True)
    return Event(origin, index, event_type, at, source, tournament,
                 ingestion.text, element.encode(),
                 hashlib.sha256(identity.encode()).hexdigest())


def _control(mode, origin, document):
    if document["control_type"] not in CONTROLS:
        raise Invalid("invalid_control")
    counts = [integer(document[name]) for name in _COUNTS]
    digest = document["event_id_sha256"]
    if (any(n is None or not 0 <= n <= _MAX_INDEX for n in counts)
            or type(document["truncated"]) is not bool
            or not isinstance(digest, str) or not _SHA256.fullmatch(digest)):
        raise Invalid("invalid_control")
    content = {name: document[name]
               for name in (*_COUNTS, "truncated", "event_id_sha256")}
    return Control(origin, document["control_type"], content)


def _utc(value):
    if isinstance(value, str) and value.endswith(("Z", "+00:00")):
        return parse_instant(value)
    return None


def _encodable(value):
    """False for a lone surrogate, which no database accepts as text."""
    try:
        value.encode()
    except UnicodeEncodeError:
        return False
    return True
