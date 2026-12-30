"""F014: F007 to F013 in one Bronze root, with an oracle written by hand.

Synthetic data only. EXPECTED comes from docs/testing/fixtures.md, not from a pipeline.
"""

import json
from decimal import Decimal
from pathlib import Path

from pipelines.episodes.test_episodes import TEAMS, f013
from pipelines.normalize.test_normalize import (
    A,
    B,
    event,
    hit,
    match_document,
    person,
    put_pair,
)

LATE = ("steam", "f010")  # arrives on path A after the first snapshot
BAD = ("steam", "bad")  # its telemetry does not match the checksum
PACE = "pace"  # 6 s of source time, so that 1x is short enough to repeat
F013_HITS = {
    "S01": 3, "S02": 2, "S03": 3, "S04": 3, "S05": 3, "S06": 3, "S07": 3, "S08": 3,
    "S09": 4, "S10": 2, "S11": 4, "S12": 2, "S13": 3, "S14": 3, "S15": 4,
    "TIE1": 4, "TIE2": 4}


def _facts(events, hits=0, kills=0, damage=0, rejected=0):
    return {"input": events + rejected, "events": events, "rejected": rejected,
            "hits": hits, "kills": kills, "damage": Decimal(damage)}


def expected():
    """{(shard, match_id): facts} of every valid match before F010 arrives."""
    found = {
        ("steam", "f007"): _facts(1, 1, damage=10),
        ("kakao", "f007"): _facts(1, 1, damage=20),
        ("steam", "f008"): _facts(3, 3, damage=30, rejected=1),
        ("steam", "f009"): _facts(5, 2, 1, 20),
        ("steam", "f009old"): _facts(5, 2, 1, 20),
        ("steam", "f011a"): _facts(1),
        ("steam", "f011b"): _facts(1),
        ("kakao", "f011c"): _facts(1),
        ("steam", "f012"): _facts(4, 0, 1),
        ("steam", "f012before"): _facts(4, 1, damage=5),
        ("steam", "f012after"): _facts(4, 1, damage=50),
        ("steam", PACE): _facts(7, 5, damage=50),
    }
    for name, (events, _) in f013().items():
        found["steam", name] = _facts(
            len(events), F013_HITS[name], damage=10 * F013_HITS[name])
    return found


def late_facts(damage):
    return _facts(3, 1, damage=damage)


def window_oracle():
    """Facts of windows 0 and 1 of F009. The hits at 59 s and 60 s are apart."""
    return [{"events": 2, "hits": 1, "kills": 0, "damage": Decimal(10)},
            {"events": 3, "hits": 1, "kills": 1, "damage": Decimal(10)}]


def filtered_pages():
    """{map: what the dashboard shows with this map filter} of F011.

    MapMissing is in no match. MapPlayers has one account in two matches of a shard,
    the same account ID in another shard, and a participant without a key.
    """
    def page(matches, damage, players, missing_key, empty=False):
        return {"matches": [matches] * 2, "damage": damage, "players": players,
                "missing_key": missing_key, "empty": empty}

    return {"MapOne": page(1, Decimal(10), 2, 0),
            "MapTwo": page(1, Decimal(20), 2, 0),
            "MapMissing": page(0, None, None, None, empty=True),
            "MapPlayers": page(3, None, 2, 1)}


def moved(telemetry, day):
    return json.loads(json.dumps(telemetry).replace("2026-12-01", day))


def _f008():
    untimed = {**hit(30, A, B, 0), "_D": None}
    return [hit(30, A, B, 0), hit(0, A, B, 0), hit(30, A, B, 0), untimed]


def _f009():
    return [event("LogMatchStart", 0), hit(60, A, B, 0), hit(59, A, B, 0),
            event("LogPlayerKillV2", 70, killer=person(A), victim=person(B)),
            event("LogMatchEnd", 90)]


def _history(damage, day):
    return moved([event("LogMatchStart", 0), event("LogPhaseChange", 10, phase=1),
                  hit(15, A, B, 0, damage=damage), event("LogMatchEnd", 60)], day)


def put_late(root, damage):
    """F010: a new match with damage 20, and later its revision with 15."""
    put_pair(root, LATE[1], LATE[0], [
        event("LogMatchStart", 0), hit(5, A, B, 0, damage=damage),
        event("LogMatchEnd", 30)], match_document(LATE[1], mapName="MapLate"))


def build(root):
    """Write every pair but F010."""
    def put(name, telemetry, shard="steam", teams=(A, B), **attributes):
        put_pair(root, name, shard, telemetry,
                 match_document(name, teams, **attributes))

    put("f007", [hit(1, A, B, 0)], mapName="MapOne")
    put("f007", [hit(1, A, B, 0, damage=20)], "kakao", mapName="MapTwo")
    put("f008", _f008())
    put("f009", _f009())
    put("f009old", moved(_f009(), "2019-06-01"))
    start = [event("LogMatchStart", 0)]
    put("f011a", start, teams=(A,), mapName="MapPlayers")
    document = match_document("f011b", (A, B), mapName="MapPlayers")
    for item in document["included"]:
        if item["id"] == f"p{B}":
            item["attributes"]["stats"]["playerId"] = None
    put_pair(root, "f011b", "steam", start, document)
    put("f011c", start, "kakao", teams=(A,), mapName="MapPlayers")
    put("f012", [event("LogMatchStart", 0), event("LogPhaseChange", 10, phase=1),
                 event("LogPlayerKillV2", 20, killer=person(A), victim=person(B)),
                 event("LogMatchEnd", 30)], mapName="MapBase")
    put("f012before", _history(5, "2026-11-30"), mapName="MapBase")
    put("f012after", _history(50, "2026-12-02"), mapName="MapBase")
    put(PACE, [event("LogMatchStart", 0), *[hit(s, A, B, 0) for s in range(1, 6)],
               event("LogMatchEnd", 6)])
    for name, (events, _) in f013().items():
        put(name, events, teams=TEAMS, gameMode="squad", mapName="MapEpisodes")
    put(BAD[1], [hit(1, A, B, 0)])
    path = Path(root) / f"bronze/telemetry/{BAD[0]}/{BAD[1]}.json"
    path.write_bytes(path.read_bytes().replace(b"10", b"11"))
