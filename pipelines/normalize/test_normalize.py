"""Unit tests on synthetic data only."""

import contextlib
import hashlib
import io
import json
import os
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest import mock

from pipelines.normalize import (
    PRIMARY_KEYS,
    SCHEMAS,
    PairError,
    SnapshotError,
    load_pair,
    normalize_match,
    normalize_snapshot,
    player_key,
    read_table,
)
from pipelines.normalize import snapshot as snapshot_module
from pipelines.normalize import transform as transform_module
from pipelines.normalize.__main__ import main
from pipelines.normalize.bronze import list_keys
from pipelines.normalize.contract import ROLES
from pipelines.normalize.report import ReportBuilder
from pipelines.normalize.values import (
    integer,
    location,
    number,
    parse_instant,
    parse_json,
    team,
)

A, B, C, D = 1, 2, 3, 4


def at(second):
    return f"2026-12-01T00:{second // 60:02d}:{second % 60:02d}Z"


def person(team_id, x=0, account=None):
    return {
        "teamId": team_id,
        "accountId": account or f"account.t{team_id}",
        "location": {"x": x, "y": 0, "z": 0},
    }


def event(kind, second, **fields):
    return {"_T": kind, "_D": at(second), **fields}


def hit(second, attacker_team, victim_team, x_m, **fields):
    values = {
        "attacker": person(attacker_team),
        "victim": person(victim_team, x_m * 100),
        "damage": 10,
        "damageTypeCategory": "Damage_Gun",
        "damageCauserName": "WeapHK416_C",
        **fields,
    }
    return event("LogPlayerTakeDamage", second, **values)


def s14():
    return [hit(12, C, B, 90), hit(0, A, B, 0), hit(4, B, A, 30),
            event("LogMatchEnd", 90)]


def f006():
    missing_time = hit(20, A, B, 0)
    del missing_time["_D"]
    return s14() + [missing_time, event("LogSomethingNew", 20)]


def match_document(match_id="m1", teams=(A, B, C), **attributes):
    included = []
    for team_id in teams:
        included.append({
            "type": "participant", "id": f"p{team_id}",
            "attributes": {"stats": {
                "playerId": f"account.t{team_id}", "name": "SECRET_NAME",
                "timeSurvived": 60}}})
        included.append({
            "type": "roster", "id": f"r{team_id}",
            "attributes": {"stats": {"teamId": team_id, "rank": team_id}},
            "relationships": {"participants": {"data": [
                {"type": "participant", "id": f"p{team_id}"}]}}})
    values = {"gameMode": "squad-fpp", "mapName": "Example",
              "matchType": "official", "duration": 95,
              "createdAt": "2026-12-01T00:00:00Z", **attributes}
    return {"data": {"type": "match", "id": match_id, "attributes": values},
            "included": included}


def encode(value):
    return json.dumps(value).encode()


def normalize(telemetry, document=None, shard="steam", match_id="m1"):
    return normalize_match(
        encode(document or match_document(match_id)), encode(telemetry),
        shard=shard, match_id=match_id, snapshot_id="s")


def quality(result, feature, event_type="*"):
    rows = [row for row in result.tables["quality"]
            if (row["feature"], row["event_type"]) == (feature, event_type)]
    if len(rows) != 1:
        raise AssertionError(f"{len(rows)} rows for {feature} {event_type}")
    return rows[0]


def counts(row):
    return row["input_count"], row["accepted_count"], row["rejected_count"]


def put_pair(root, match_id="m1", shard="steam", telemetry=None, document=None,
             changes=None):
    """Write a pair with the fields of the Go struct storage.Manifest.

    changes replaces manifest fields without moving the files.
    """
    match = encode(document or match_document(match_id))
    events = encode(f006() if telemetry is None else telemetry)
    manifest = {
        "schema_version": 1,
        "shard": shard,
        "match_id": match_id,
        "fetched_at": "2026-12-28T01:02:03.123456789Z",
        "match_bytes": len(match),
        "telemetry_bytes": len(events),
        "match_sha256": hashlib.sha256(match).hexdigest(),
        "telemetry_sha256": hashlib.sha256(events).hexdigest(),
        "telemetry_verification": "asset_link",
        "status": "complete",
        **(changes or {}),
    }
    for kind, data in (("matches", match), ("telemetry", events),
                       ("manifests", encode(manifest) + b"\n")):
        path = Path(root) / "bronze" / kind / shard / (match_id + ".json")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


class ValuesTest(unittest.TestCase):
    def test_instant_is_utc_and_keeps_precision(self):
        for source, want in {
            "2026-12-01T00:00:00Z": "2026-12-01T00:00:00Z",
            "2026-12-01T07:00:00.1234567890+07:00":
                "2026-12-01T00:00:00.1234567890Z",
            "2026-11-30T23:30:00-00:30": "2026-12-01T00:00:00Z",
        }.items():
            with self.subTest(source):
                self.assertEqual(parse_instant(source).text, want)

    def test_instant_refuses_bad_text(self):
        for source in (None, 1, "", "2026-12-01", "2026-12-01T00:00:00",
                       "2026-13-01T00:00:00Z", "2026-12-01T00:00:60Z",
                       "2026-12-01T00:00:00+24:00", "0001-01-01T00:00:00+01:00"):
            with self.subTest(source):
                self.assertIsNone(parse_instant(source))

    def test_instant_orders_beyond_microseconds(self):
        early = parse_instant("2026-12-01T00:00:00.00000001Z")
        late = parse_instant("2026-12-01T00:00:00.0000001Z")
        same = parse_instant("2026-12-01T00:00:00.000000100Z")
        self.assertLess(early.order, late.order)
        self.assertEqual(late.order, same.order)
        self.assertEqual(
            parse_instant(at(90)).minus(parse_instant(at(0))), 90.0)

    def test_numbers(self):
        self.assertEqual(number(3), 3.0)
        for value in (None, True, "3", float("inf"), 10 ** 400):
            self.assertIsNone(number(value))
        for value in (True, 1.0, "1", None):
            self.assertIsNone(integer(value))
        self.assertEqual([team(v) for v in (7, 0, -1, None)],
                         ["7", None, None, None])

    def test_json_is_strict(self):
        for raw in (b"[NaN]", b"[Infinity]", b"[1", b'["\xff"]'):
            with self.subTest(raw), self.assertRaises(ValueError):
                parse_json(raw)

    def test_location(self):
        self.assertEqual(location({"x": 3000, "y": 0, "z": -100}),
                         ((30.0, 0.0, -1.0), None))
        self.assertEqual(location({"x": 1, "y": None})[1], "invalid_location")
        self.assertEqual(location(None)[1], "missing_location")
        self.assertIsNone(location({"x": 816000, "y": 0}, 816000)[1])
        self.assertEqual(location({"x": 816001, "y": 0}, 816000),
                         ((None, None, None), "outside_map"))
        for x, y in ((-1, 0), (0, -1)):
            for size in (None, 816000):
                with self.subTest(x=x, y=y, size=size):
                    self.assertEqual(location({"x": x, "y": y}, size),
                                     ((None, None, None), "outside_map"))


class EventsTest(unittest.TestCase):
    def test_f006_order_index_and_reconciliation(self):
        telemetry = f006()
        result = normalize(telemetry)
        self.assertEqual([row["event_index"] for row in result.tables["events"]],
                         [1, 2, 0, 5, 3])
        self.assertEqual(
            [(r["event_index"], r["stage"], r["reason"], r["raw_path"])
             for r in result.tables["rejects"]],
            [(4, "event", "missing_timestamp", "bronze/telemetry/steam/m1.json")])
        for kind, total in Counter(e["_T"] for e in telemetry).items():
            row = quality(result, "event", kind)
            rejected = 1 if kind == "LogPlayerTakeDamage" else 0
            self.assertEqual(counts(row), (total, total - rejected, rejected))
        self.assertFalse(
            quality(result, "known_type", "LogSomethingNew")["eligible"])
        self.assertEqual(sum(r["valid_for_combat"]
                             for r in result.tables["events"]), 3)

    def test_malformed_elements_are_rejected_with_index(self):
        result = normalize([None, 7, {"_D": at(0)}, {"_T": 1, "_D": at(0)},
                            {"_T": "LogMatchStart", "_D": "yesterday"},
                            event("LogMatchStart", 0)])
        self.assertEqual(
            [(r["event_index"], r["reason"]) for r in result.tables["rejects"]],
            [(0, "not_an_object"), (1, "not_an_object"),
             (2, "missing_event_type"), (3, "missing_event_type"),
             (4, "invalid_timestamp")])
        self.assertEqual(counts(quality(result, "event", "unknown")), (4, 0, 4))
        self.assertEqual(counts(quality(result, "event", "LogMatchStart")),
                         (2, 1, 1))

    def test_equal_times_keep_the_raw_order(self):
        result = normalize([hit(5, A, B, 0), hit(4, A, B, 0), hit(5, B, A, 0)])
        self.assertEqual([r["event_index"] for r in result.tables["events"]],
                         [1, 0, 2])

    def test_damage_units_and_projection(self):
        result = normalize([hit(1, A, B, 30)])
        row = result.tables["damage_events"][0]
        self.assertEqual(
            (row["victim_x_m"], row["victim_y_m"], row["attacker_team"],
             row["victim_team"], row["damage"], row["weapon_id"]),
            (30.0, 0.0, "1", "2", 10.0, "WeapHK416_C"))
        self.assertEqual(row["attacker_key"], player_key("steam", "account.t1"))
        projected = result.tables["events"][0]
        self.assertEqual({name: projected[name] for name in row}, row)

    def test_null_location_keeps_the_hit(self):
        victim = person(B)
        victim["location"] = None
        result = normalize([hit(1, A, B, 0, victim=victim)])
        row = result.tables["events"][0]
        self.assertTrue(row["valid_for_combat"])
        self.assertIsNone(row["victim_x_m"])
        location_row = quality(result, "victim_location", "LogPlayerTakeDamage")
        self.assertEqual(location_row["reason"], "missing_location=1")
        self.assertFalse(location_row["eligible"])

    def test_combat_reasons(self):
        cases = {
            "invalid_damage": {"damage": -1},
            "zero_damage": {"damage": 0},
            "environment": {"damageTypeCategory": "Damage_BlueZone"},
            "no_attacker": {"attacker": None},
            "attacker_team_unknown": {"attacker": person(0)},
            "victim_team_unknown": {"victim": person(9)},
            "same_team": {"attacker": person(B, 0, "account.mate")},
            "attacker_team_conflict": {"attacker": person(C, 0, "account.t1")},
            "victim_team_conflict": {"victim": person(C, 0, "account.t2")},
        }
        for reason, fields in cases.items():
            with self.subTest(reason):
                result = normalize([hit(1, A, B, 0, **fields)])
                self.assertFalse(result.tables["events"][0]["valid_for_combat"])
                self.assertEqual(len(result.tables["damage_events"]), 1)
                row = quality(result, "combat", "LogPlayerTakeDamage")
                self.assertEqual(row["reason"], reason + "=1")

    def test_self_damage_is_never_a_hit(self):
        cases = {
            "same team": (person(A), person(A), True),
            "victim claims another team": (
                person(A), person(B, 0, "account.t1"), True),
            "attacker claims another team": (
                person(B, 0, "account.t1"), person(A), True),
            "account without participant": (
                person(A, 0, "account.x"), person(B, 0, "account.x"), False),
        }
        for name, (attacker, victim, linked) in cases.items():
            with self.subTest(name):
                result = normalize([
                    hit(2, A, B, 0),
                    hit(1, A, B, 0, attacker=attacker, victim=victim)])
                self.assertEqual(
                    [(r["event_index"], r["valid_for_combat"])
                     for r in result.tables["events"]], [(1, False), (0, True)])
                row = result.tables["damage_events"][0]
                self.assertEqual((row["event_index"], row["damage"]), (1, 10.0))
                key = player_key("steam", "account.t1") if linked else None
                self.assertEqual((row["attacker_key"], row["victim_key"]),
                                 (key, key))
                self.assertEqual(result.tables["rejects"], [])
                self.assertEqual(result.facts["hits"]["total"], 1)
                combat = quality(result, "combat", "LogPlayerTakeDamage")
                self.assertEqual((counts(combat), combat["reason"]),
                                 ((2, 1, 1), "self_damage=1"))

    def test_team_must_match_the_participant(self):
        result = normalize([
            hit(1, A, B, 0, victim=person(C, 0, "account.t2"))])
        row = result.tables["damage_events"][0]
        self.assertEqual((row["attacker_team"], row["victim_team"]), ("1", None))
        self.assertEqual(row["victim_key"], player_key("steam", "account.t2"))
        found = quality(result, "victim_team", "LogPlayerTakeDamage")
        self.assertEqual((counts(found), found["reason"]),
                         ((1, 0, 1), "team_conflict=1"))
        self.assertEqual(result.facts["hits"]["total"], 0)

    def test_missing_damage_stays_null(self):
        result = normalize([hit(1, A, B, 0, damage=None)])
        self.assertIsNone(result.tables["damage_events"][0]["damage"])

    def test_phase_never_comes_from_the_future(self):
        result = normalize([
            hit(10, A, B, 0),                      # same time, before the marker
            event("LogPhaseChange", 10, phase=1),
            hit(10, B, A, 0),                      # same time, after the marker
            hit(9, A, B, 0),
            event("LogPhaseChange", 20, phase=None),
            hit(21, A, B, 0),
        ])
        phases = {r["event_index"]: r["phase"] for r in result.tables["events"]}
        self.assertEqual(phases, {3: "unknown", 0: "unknown", 1: "1", 2: "1",
                                  4: "unknown", 5: "unknown"})

    def test_other_fact_tables(self):
        result = normalize([
            event("LogPlayerKillV2", 1, killer=person(A, 100), victim=person(B, 200),
                  finisher=person(C),
                  killerDamageInfo={"damageCauserName": "WeapHK416_C"}),
            event("LogPlayerMakeGroggy", 2, attacker=person(A), victim=person(B)),
            event("LogPlayerRevive", 3, reviver=person(A), victim=person(A)),
            event("LogPlayerPosition", 4, character=person(A, 500)),
            event("LogGameStatePeriodic", 5, gameState={
                "safetyZonePosition": {"x": 100, "y": 200, "z": 0},
                "safetyZoneRadius": 300}),
            event("LogGameStatePeriodic", 6, gameState={
                "safetyZonePosition": {"x": 100, "y": 200, "z": 0},
                "safetyZoneRadius": -1}),
        ])
        kill = result.tables["kill_events"][0]
        self.assertEqual((kill["killer_x_m"], kill["victim_x_m"],
                          kill["weapon_id"]), (1.0, 2.0, "WeapHK416_C"))
        self.assertEqual(kill["finisher_key"], player_key("steam", "account.t3"))
        self.assertEqual(len(result.tables["knock_events"]), 1)
        self.assertEqual(len(result.tables["revive_events"]), 1)
        self.assertEqual(result.tables["positions"][0]["x_m"], 5.0)
        self.assertEqual([z["radius_m"] for z in result.tables["zones"]],
                         [3.0, None])

    def test_role_seen_in_some_events_uses_all_as_denominator(self):
        result = normalize([event("LogNew", 1), event("LogNew", 2,
                                                       character=person(A))])
        row = quality(result, "character_team", "LogNew")
        self.assertEqual((counts(row), row["reason"]),
                         ((2, 1, 1), "no_character=1"))

    def test_known_map_bounds(self):
        document = match_document(mapName="Savage_Main")
        result = normalize([hit(1, A, B, 4081)], document)
        self.assertIsNone(result.tables["events"][0]["victim_x_m"])
        self.assertEqual(
            quality(result, "victim_location", "LogPlayerTakeDamage")["reason"],
            "outside_map=1")

    def test_finite_and_verified_locations_are_counted_apart(self):
        for name, x_m, usable, verified in (
                ("Example", 30, None, "map_bounds_unknown=1"),
                ("Example", -30, "outside_map=1", "outside_map=1"),
                ("Savage_Main", 30, None, None),
                ("Savage_Main", 4081, "outside_map=1", "outside_map=1")):
            with self.subTest(map=name, x_m=x_m):
                result = normalize([hit(1, A, B, x_m)],
                                   match_document(mapName=name))
                row = result.tables["damage_events"][0]
                self.assertEqual(row["victim_x_m"],
                                 float(x_m) if usable is None else None)
                self.assertTrue(result.tables["events"][0]["valid_for_combat"])
                for feature, want in (("victim_location", usable),
                                      ("victim_location_in_map", verified)):
                    found = quality(result, feature, "LogPlayerTakeDamage")
                    self.assertEqual(found["reason"], want)
                    self.assertEqual(found["eligible"], want is None)

    def test_zone_centre_is_checked_against_the_map(self):
        for name, x, centre, usable, verified in (
                ("Savage_Main", 408000, 4080.0, None, None),
                ("Savage_Main", 408001, None, "outside_map=1", "outside_map=1"),
                ("Example", 408001, 4080.01, None, "map_bounds_unknown=1"),
                ("Example", -1, None, "outside_map=1", "outside_map=1")):
            with self.subTest(map=name, x=x):
                result = normalize([event("LogGameStatePeriodic", 1, gameState={
                    "safetyZonePosition": {"x": x, "y": 0, "z": 0},
                    "safetyZoneRadius": 300})], match_document(mapName=name))
                row = result.tables["zones"][0]
                self.assertEqual((row["center_x_m"], row["radius_m"]),
                                 (centre, 3.0))
                for feature, want in (("zone", usable),
                                      ("zone_location_in_map", verified)):
                    self.assertEqual(quality(
                        result, feature, "LogGameStatePeriodic")["reason"], want)

    def test_rejected_events_count_in_zone_coverage(self):
        state = {"safetyZonePosition": {"x": 100, "y": 200, "z": 0},
                 "safetyZoneRadius": 300}
        missing = event("LogGameStatePeriodic", 2, gameState=state)
        del missing["_D"]
        invalid = event("LogGameStatePeriodic", 3, gameState=state)
        invalid["_D"] = "yesterday"
        result = normalize(
            [event("LogGameStatePeriodic", 1, gameState=state), missing, invalid],
            match_document(mapName="Savage_Main"))
        self.assertEqual([z["event_index"] for z in result.tables["zones"]], [0])
        for feature in ("zone", "zone_location_in_map"):
            with self.subTest(feature):
                row = quality(result, feature, "LogGameStatePeriodic")
                self.assertEqual((counts(row), row["reason"]),
                                 ((3, 1, 2), "event_rejected=2"))

    def test_weapon_codes_are_shared_by_damage_knock_and_kill(self):
        for code, want, reason in (
                ("WeapHK416_C", "WeapHK416_C", None),
                ("WeapDuncansHK416_C", "WeapHK416_C", None),
                ("SomethingElse_C", "unknown", "unknown_weapon=1"),
                (None, None, "missing_weapon=1"),
                (7, None, "missing_weapon=1")):
            with self.subTest(code=code):
                result = normalize([
                    hit(1, A, B, 0, damageCauserName=code),
                    event("LogPlayerMakeGroggy", 2, attacker=person(A),
                          victim=person(B), damageCauserName=code),
                    event("LogPlayerKillV2", 3, killer=person(A),
                          victim=person(B),
                          killerDamageInfo={"damageCauserName": code})])
                for table, kind in (("damage_events", "LogPlayerTakeDamage"),
                                    ("knock_events", "LogPlayerMakeGroggy"),
                                    ("kill_events", "LogPlayerKillV2")):
                    self.assertEqual(result.tables[table][0]["weapon_id"], want)
                    self.assertEqual(
                        quality(result, "weapon", kind)["reason"], reason)
                self.assertEqual(result.tables["events"][0]["weapon_id"], want)
                self.assertNotIn("SomethingElse_C", json.dumps(result.tables))

    def test_rejected_events_count_in_weapon_coverage(self):
        row = quality(normalize(f006()), "weapon", "LogPlayerTakeDamage")
        self.assertEqual((counts(row), row["reason"]),
                         ((4, 3, 1), "event_rejected=1"))

    def test_rows_follow_the_schema(self):
        types = {"string": str, "time": str, "int": int, "long": int,
                 "double": float, "bool": bool}
        for table, rows in normalize(f006()).tables.items():
            for row in rows:
                self.assertEqual(list(row), [c[0] for c in SCHEMAS[table]])
                for name, kind, nullable in SCHEMAS[table]:
                    if row[name] is None:
                        self.assertTrue(nullable, (table, name))
                    else:
                        self.assertIs(type(row[name]), types[kind], (table, name))
            keys = [tuple(r[k] for k in PRIMARY_KEYS[table]) for r in rows]
            self.assertEqual(len(keys), len(set(keys)))


class MatchTest(unittest.TestCase):
    def test_empty_training_keeps_structure_without_roster(self):
        document = match_document(teams=(), gameMode="training",
                                  matchType="training")
        result = normalize(s14(), document)
        self.assertFalse(result.tables["matches"][0]["roster_valid"])
        self.assertEqual(len(result.tables["events"]), 4)
        self.assertEqual(result.tables["participants"], [])
        row = quality(result, "roster")
        self.assertFalse(row["eligible"])
        self.assertIn("empty_participants", row["reason"])
        self.assertEqual(counts(row), (0, 0, 0))
        self.assertFalse(quality(result, "bot")["eligible"])

    def test_no_combat_without_a_valid_roster(self):
        broken = match_document()
        broken["included"] = [i for i in broken["included"] if i["id"] != "r3"]
        for name, document in (("empty", match_document(teams=())),
                               ("invalid", broken)):
            with self.subTest(name):
                result = normalize([hit(1, A, B, 30)], document)
                self.assertFalse(result.tables["matches"][0]["roster_valid"])
                row = result.tables["events"][0]
                self.assertEqual(
                    (row["event_index"], row["attacker_team"], row["victim_team"],
                     row["valid_for_combat"], row["damage"], row["victim_x_m"]),
                    (0, None, None, False, 10.0, 30.0))
                self.assertEqual(len(result.tables["damage_events"]), 1)
                self.assertEqual(result.tables["rejects"], [])
                self.assertEqual(result.facts["hits"]["total"], 0)
                for feature in ("combat", "attacker_team", "victim_team"):
                    found = quality(result, feature, "LogPlayerTakeDamage")
                    self.assertEqual((found["eligible"], found["reason"]),
                                     (False, "roster_invalid=1"))

    def test_empty_telemetry_is_reported(self):
        result = normalize([])
        self.assertEqual(len(result.tables["matches"]), 1)
        self.assertEqual([(r["event_index"], r["reason"])
                          for r in result.tables["rejects"]],
                         [(None, "telemetry_empty")])
        self.assertEqual(
            quality(result, "combat", "LogPlayerTakeDamage")["reason"], "no_events")

    def test_roster_rows(self):
        result = normalize(s14())
        self.assertTrue(result.tables["matches"][0]["roster_valid"])
        self.assertEqual([(t["team_id"], t["rank"])
                          for t in result.tables["teams"]],
                         [("1", 1), ("2", 2), ("3", 3)])
        first = result.tables["participants"][0]
        self.assertEqual((first["participant_id"], first["team_id"], first["kind"],
                          first["survival_s"]), ("p1", "1", "unknown", 60.0))
        self.assertNotIn("SECRET_NAME", json.dumps(result.tables))
        self.assertNotIn("account.t1", json.dumps(result.tables))

    def test_two_rosters_with_one_team_are_invalid(self):
        document = match_document()
        for item in document["included"]:
            if item["id"] == "r2":
                item["attributes"]["stats"]["teamId"] = 1
        result = normalize(s14(), document)
        self.assertFalse(result.tables["matches"][0]["roster_valid"])
        self.assertEqual([t["team_id"] for t in result.tables["teams"]], ["3"])
        self.assertIn("duplicate_team", quality(result, "roster")["reason"])

    def test_ambiguous_player_is_not_linked(self):
        document = match_document()
        for item in document["included"]:
            if item["id"] == "p2":
                item["attributes"]["stats"]["playerId"] = "account.t1"
        result = normalize([hit(1, A, C, 0)], document)
        self.assertIsNone(result.tables["damage_events"][0]["attacker_key"])
        self.assertEqual(
            quality(result, "attacker_player", "LogPlayerTakeDamage")["reason"],
            "ambiguous_player=1")

    def kinds_result(self):
        """Three opposing hits between four players, then one self-damage."""
        document = match_document(teams=(A, B, C, D))
        people = [i for i in document["included"] if i["type"] == "participant"]
        people[0]["attributes"]["stats"]["playerId"] = "ai.1"
        people[1]["attributes"]["stats"]["playerId"] = "other"
        other = person(B, 0, "other")
        return normalize([hit(1, A, B, 0, attacker=person(A, 0, "ai.1"),
                              victim=other),
                          hit(2, C, B, 0, victim=other),
                          hit(3, C, D, 0),
                          hit(4, C, B, 0, victim=person(B, 0, "account.t3"))],
                         document)

    def test_id_prefix_does_not_decide_the_kind(self):
        result = self.kinds_result()
        self.assertEqual([p["kind"] for p in result.tables["participants"]],
                         ["unknown"] * 4)
        row = quality(result, "bot")
        self.assertEqual((counts(row), row["eligible"], row["reason"]),
                         ((4, 0, 4), False, "unknown_kind=4"))
        self.assertEqual(result.facts["hits"], {
            "total": 3, "with_known_bot": 0, "with_unknown_kind": 3})
        report = ReportBuilder()
        report.add(result.facts)
        hits = report.build("s")["groups"][0]["hits"]
        self.assertIsNone(hits["without_known_bot"])
        self.assertIsNone(hits["without_known_bot_rate"])

    def test_sensitivity_with_a_verified_signal(self):
        verified = {"ai.1": "bot", "account.t3": "human", "account.t4": "human"}
        with mock.patch.object(transform_module, "player_kind",
                               lambda account: verified.get(account, "unknown")):
            result = self.kinds_result()
        self.assertEqual([p["kind"] for p in result.tables["participants"]],
                         ["bot", "unknown", "human", "human"])
        report = ReportBuilder()
        report.add(result.facts)
        self.assertEqual(report.build("s")["groups"][0]["hits"], {
            "total": 3, "with_known_bot": 1, "with_unknown_kind": 1,
            "without_known_bot": 2, "without_known_bot_rate": 2 / 3})

    def test_duration_choice(self):
        start, end = event("LogMatchStart", 0), event("LogMatchEnd", 90)
        cases = (
            ([start, end], 95, (90.0, "telemetry_start_end"), -5.0, True),
            ([end], 95, (95.0, "match_attributes"), None, False),
            ([start, start, end], 95, (95.0, "match_attributes"), None, False),
            ([start], 0, (None, None), None, False),
            ([event("LogMatchStart", 91), end], None, (None, None), None, False),
        )
        for telemetry, given, want, delta, eligible in cases:
            with self.subTest(telemetry=telemetry, given=given):
                result = normalize(telemetry, match_document(duration=given))
                row = result.tables["matches"][0]
                self.assertEqual((row["duration_s"], row["duration_source"]), want)
                self.assertEqual(result.facts["duration"]["delta_s"], delta)
                self.assertEqual(quality(result, "duration")["eligible"], eligible)

    def test_end_before_start_clears_both(self):
        result = normalize([event("LogMatchStart", 5), event("LogMatchEnd", 1)])
        row = result.tables["matches"][0]
        self.assertEqual((row["start_at"], row["end_at"]), (None, None))

    def test_unusable_documents(self):
        good = encode(match_document())
        cases = {
            ("match", "invalid_json"): (b"{", b"[]"),
            ("match", "invalid_schema"): (b"[]", b"[]"),
            ("match", "match_id_mismatch"): (encode(match_document("m2")), b"[]"),
            ("match", "shard_mismatch"):
                (encode(match_document(shardId="kakao")), b"[]"),
            ("telemetry", "invalid_json"): (good, b"[NaN]"),
            ("telemetry", "invalid_schema"): (good, b"{}"),
        }
        for want, (match, telemetry) in cases.items():
            with self.subTest(want), self.assertRaises(PairError) as caught:
                normalize_match(match, telemetry, shard="steam", match_id="m1",
                                snapshot_id="s")
            self.assertEqual((caught.exception.stage, caught.exception.reason), want)


class ReportRoleTest(unittest.TestCase):
    """Role coverage over several matches (CR-006-09)."""

    def groups(self, *matches):
        """Coverage by mode of (match_id, mode, telemetry) in the given order."""
        report = ReportBuilder()
        for match_id, mode, telemetry in matches:
            document = match_document(match_id, gameMode=mode,
                                      mapName="Savage_Main")
            report.add(normalize(telemetry, document, match_id=match_id).facts)
        built = report.build("s")
        self.assertEqual(report.build("s"), built)
        return {group["mode"]: {(c["feature"], c["event_type"]): c
                                for c in group["coverage"]}
                for group in built["groups"]}

    def check(self, row, accepted, reasons, eligible_matches):
        rejected = sum(reasons.values())
        self.assertEqual(
            (row["input_count"], row["accepted_count"], row["rejected_count"],
             row["rate"], row["reasons"], row["eligible_matches"]),
            (accepted + rejected, accepted, rejected,
             accepted / (accepted + rejected), reasons, eligible_matches))

    def test_match_without_the_role_counts_in_either_order(self):
        for role in ROLES:
            having = ("m1", "squad", [event("LogNew", 1, **{role: person(A)})])
            lacking = ("m2", "squad", [event("LogNew", 1)])
            for matches in ((having, lacking), (lacking, having)):
                coverage = self.groups(*matches)["squad"]
                for name in ("team", "location", "location_in_map", "player"):
                    with self.subTest(role=role, name=name, first=matches[0][0]):
                        self.check(coverage[role + "_" + name, "LogNew"],
                                   1, {"no_" + role: 1}, 1)

    def test_gaps_within_and_between_matches_count_once(self):
        untimed = event("LogNew", 2)
        del untimed["_D"]
        matches = [
            ("m1", "squad", [event("LogNew", 1),
                             event("LogNew", 2, character=person(A))]),
            ("m2", "squad", [event("LogNew", 1), untimed]),
            ("m3", "squad", [event("LogNew", 1, character=person(9))]),
        ]
        for order in (matches, matches[::-1]):
            with self.subTest(first=order[0][0]):
                coverage = self.groups(*order)["squad"]
                self.check(coverage["character_team", "LogNew"], 1,
                           {"no_character": 3, "team_not_in_roster": 1}, 1)
                self.check(coverage["character_location", "LogNew"], 2,
                           {"no_character": 3}, 2)
                self.assertEqual(coverage["event", "LogNew"]["input_count"], 5)

    def test_other_groups_and_event_types_do_not_count(self):
        coverage = self.groups(
            ("m1", "squad", [event("LogNew", 1, character=person(A)),
                             event("LogOther", 2)]),
            ("m2", "solo", [event("LogNew", 1)]))
        self.check(coverage["squad"]["character_team", "LogNew"], 1, {}, 1)
        self.assertNotIn(("character_team", "LogOther"), coverage["squad"])
        self.assertNotIn(("character_team", "LogNew"), coverage["solo"])

    def test_declared_roles_are_not_filled_twice(self):
        coverage = self.groups(
            ("m1", "squad", [hit(1, A, B, 0)]),
            ("m2", "squad", [hit(1, A, B, 0, attacker=None)]))["squad"]
        self.check(coverage["attacker_team", "LogPlayerTakeDamage"], 1,
                   {"no_attacker": 1}, 1)
        self.check(coverage["victim_team", "LogPlayerTakeDamage"], 2, {}, 2)


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.data = Path(temporary.name) / "data"
        self.out = Path(temporary.name) / "out"

    def rows(self, result, table):
        return list(read_table(result.path, table))

    def test_manifest_checks(self):
        cases = {
            "schema_version": 2, "shard": "kakao", "match_id": "other",
            "fetched_at": "0001-01-01T00:00:00Z", "match_bytes": True,
            "telemetry_bytes": 0, "match_sha256": "A" * 64,
            "telemetry_verification": "guess", "status": "partial",
        }
        for name, value in cases.items():
            with self.subTest(name):
                put_pair(self.data, changes={name: value})
                with self.assertRaises(PairError) as caught:
                    load_pair(self.data, "steam", "m1")
                self.assertEqual(caught.exception.reason, "manifest_invalid")
        put_pair(self.data)
        self.assertEqual(json.loads(
            load_pair(self.data, "steam", "m1").telemetry_bytes), f006())

    def test_corrupt_pair_does_not_stop_others(self):
        put_pair(self.data, "bad")
        put_pair(self.data, "good")
        path = self.data / "bronze/telemetry/steam/bad.json"
        path.write_bytes(path.read_bytes().replace(b"10", b"11"))
        result = normalize_snapshot(self.data, self.out)
        self.assertEqual([m["match_id"] for m in self.rows(result, "matches")],
                         ["good"])
        failed = [r for r in self.rows(result, "rejects") if r["match_id"] == "bad"]
        self.assertEqual(
            [(r["event_index"], r["stage"], r["reason"]) for r in failed],
            [(None, "telemetry", "telemetry_checksum_mismatch")])
        self.assertEqual(result.report["failed_matches"], 1)

    def test_missing_files_and_symlinks(self):
        put_pair(self.data)
        with self.assertRaises(PairError) as caught:
            load_pair(self.data, "steam", "absent")
        self.assertEqual(caught.exception.reason, "manifest_missing")
        path = self.data / "bronze/matches/steam/m1.json"
        moved = path.with_name("moved.json")
        path.rename(moved)
        path.symlink_to(moved)
        with self.assertRaises(PairError) as caught:
            load_pair(self.data, "steam", "m1")
        self.assertEqual(caught.exception.reason, "match_not_regular")
        with self.assertRaises(ValueError):
            load_pair(self.data, "..", "m1")

    def test_listing_does_not_follow_symlinks(self):
        outside = self.data.with_name("outside")
        put_pair(outside, "OUTSIDE_NAME")
        for link in ("bronze", "bronze/manifests", "bronze/manifests/steam"):
            with self.subTest(link):
                data = self.data / link.replace("/", "-")
                path = data / link
                path.parent.mkdir(parents=True)
                path.symlink_to(outside / link, target_is_directory=True)
                opened = []
                iterdir = Path.iterdir

                def spy(directory):
                    opened.append(directory)
                    return iterdir(directory)

                with mock.patch.object(Path, "iterdir", spy):
                    self.assertEqual(list_keys(data), ([], 1))
                self.assertNotIn(path, opened)
                with self.assertRaises(SnapshotError) as caught:
                    normalize_snapshot(data, self.out)
                self.assertNotIn("OUTSIDE_NAME", str(caught.exception))
                self.assertFalse(self.out.exists())

    def test_linked_shard_does_not_hide_the_others(self):
        outside = self.data.with_name("outside")
        put_pair(outside, "OUTSIDE_NAME", shard="other")
        put_pair(self.data)
        (self.data / "bronze/manifests/other").symlink_to(
            outside / "bronze/manifests/other", target_is_directory=True)
        result = normalize_snapshot(self.data, self.out)
        self.assertEqual([m["match_id"] for m in self.rows(result, "matches")],
                         ["m1"])
        self.assertEqual(result.manifest["ignored_unsafe_names"], 1)
        for path in result.path.rglob("*.json*"):
            self.assertNotIn(b"OUTSIDE_NAME", path.read_bytes())

    def test_same_id_in_two_shards(self):
        put_pair(self.data, shard="steam", telemetry=[hit(1, A, B, 0)])
        put_pair(self.data, shard="tournament",
                 telemetry=[hit(1, A, B, 0, damage=20)])
        result = normalize_snapshot(self.data, self.out)
        self.assertEqual(
            [(r["shard"], r["source_type"], r["event_index"], r["damage"])
             for r in self.rows(result, "damage_events")],
            [("steam", "steam", 0, 10.0), ("tournament", "tournament", 0, 20.0)])
        people = self.rows(result, "participants")
        self.assertEqual(len({p["player_key"] for p in people}), 6)

    def test_rerun_is_byte_identical(self):
        for match_id in ("m2", "m1"):
            put_pair(self.data, match_id)
        first = normalize_snapshot(self.data, self.out)
        again = normalize_snapshot(self.data, self.out,
                                   [("steam", "m2"), ("steam", "m1"),
                                    ("steam", "m1")])
        other = normalize_snapshot(self.data, self.out.with_name("other"))
        self.assertEqual((first.reused, again.reused), (False, True))
        self.assertEqual(first.snapshot_id, other.snapshot_id)
        files = [p.relative_to(first.path) for p in first.path.rglob("*.json*")]
        self.assertEqual(len(files), len(SCHEMAS) + 2)
        for name in files:
            self.assertEqual((first.path / name).read_bytes(),
                             (other.path / name).read_bytes())
        self.assertEqual([p.name for p in self.out.iterdir()], [first.snapshot_id])

    def test_manifest_describes_outputs(self):
        put_pair(self.data)
        result = normalize_snapshot(self.data, self.out, run_id="run-1")
        manifest = json.loads((result.path / "manifest.json").read_text())
        self.assertEqual(manifest, result.manifest)
        self.assertEqual(manifest["run_id"], "run-1")
        for name, summary in manifest["outputs"].items():
            data = (result.path / name).read_bytes()
            self.assertEqual(hashlib.sha256(data).hexdigest(), summary["sha256"])
            self.assertEqual(data.count(b"\n"), summary["rows"])

    def test_altered_snapshot_is_not_overwritten(self):
        put_pair(self.data)
        result = normalize_snapshot(self.data, self.out)
        path = result.path / "silver/events.jsonl"
        path.write_text("changed\n")
        with self.assertRaises(SnapshotError):
            normalize_snapshot(self.data, self.out)
        self.assertEqual(path.read_text(), "changed\n")

    def test_rerun_opens_only_a_plain_snapshot(self):
        def move_and_link(path, outside):
            path.rename(outside)
            path.symlink_to(outside, target_is_directory=outside.is_dir())

        def dangling(path, outside):
            path.rename(outside)
            path.symlink_to(outside.with_name("absent"))

        def plain_file(path, outside):
            path.rename(outside)
            path.write_bytes(b"x")

        def fifo(path, outside):
            path.rename(outside)
            os.mkfifo(path)

        cases = [("root-link", ".", move_and_link), ("root-dangling", ".", dangling),
                 ("root-file", ".", plain_file),
                 ("directory-link", "silver", move_and_link),
                 ("file-link", "manifest.json", move_and_link)]
        if hasattr(os, "mkfifo"):
            cases += [("root-fifo", ".", fifo),
                      ("file-fifo", "silver/events.jsonl", fifo)]
        put_pair(self.data)
        rglob = Path.rglob
        for name, part, damage in cases:
            with self.subTest(name):
                out = self.out.with_name(name)
                target = normalize_snapshot(self.data, out).path
                # The moved copy is identical, so only its location is wrong.
                damage(target / part, out.with_name(name + "-outside"))
                opened = []
                walked = []

                def spy_open(path, *args, **kwargs):
                    opened.append(Path(path))
                    return open(path, *args, **kwargs)

                def spy_rglob(path, pattern):
                    walked.append(path)
                    return rglob(path, pattern)

                with mock.patch.object(snapshot_module, "open", spy_open,
                                       create=True), \
                        mock.patch.object(Path, "rglob", spy_rglob), \
                        self.assertRaises(SnapshotError):
                    normalize_snapshot(self.data, out)
                self.assertTrue(opened)
                for path in opened:
                    self.assertTrue(path.relative_to(target.parent).parts[0]
                                    .startswith(".staging-"), path)
                self.assertEqual(target in walked, part != ".")
                self.assertEqual(os.listdir(out), [target.name])

    def test_failed_write_publishes_nothing(self):
        put_pair(self.data)
        with mock.patch.object(snapshot_module, "_write_json",
                               side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                normalize_snapshot(self.data, self.out)
        self.assertEqual(list(self.out.iterdir()), [])

    def test_output_location(self):
        put_pair(self.data)
        with self.assertRaises(ValueError):
            normalize_snapshot(self.data, self.data / "bronze" / "silver")
        repository = self.out.with_name("repository")
        (repository / ".git").mkdir(parents=True)
        with self.assertRaises(ValueError):
            normalize_snapshot(self.data, repository / "data")

    def test_report_by_mode(self):
        put_pair(self.data, "m1", document=match_document("m1", gameMode="squad"))
        put_pair(self.data, "m2", document=match_document("m2", gameMode="squad"))
        put_pair(self.data, "m3", document=match_document(
            "m3", gameMode="squad", matchType="airoyale"))
        put_pair(self.data, "m4", document=match_document(
            "m4", teams=(), gameMode="training", matchType="training"))
        report = normalize_snapshot(self.data, self.out).report
        groups = {(g["mode"], g["match_type"]): g for g in report["groups"]}
        self.assertEqual({k: g["match_count"] for k, g in groups.items()}, {
            ("squad", "official"): 2, ("squad", "airoyale"): 1,
            ("training", "training"): 1})
        coverage = {(c["feature"], c["event_type"]): c
                    for c in groups["squad", "official"]["coverage"]}
        damage = coverage["event", "LogPlayerTakeDamage"]
        self.assertEqual((damage["input_count"], damage["accepted_count"],
                          damage["rate"]), (8, 6, 0.75))
        self.assertEqual(damage["reasons"], {"missing_timestamp": 2})
        self.assertEqual(groups["training", "training"]["roster_valid_matches"], 0)
        self.assertEqual(report["airoyale"]["match_count"], 1)
        self.assertEqual(report["airoyale"]["hits"]["total"], 3)
        self.assertEqual(len(report["durations"]), 4)

    def test_command_line(self):
        put_pair(self.data)
        args = ["--data-root", str(self.data), "--output", str(self.out)]
        cases = ((args + ["--match", "steam/m1"], 0),
                 (args + ["--match", "steam/absent"], 1),
                 (args + ["--match", "steam/../m1"], 2))
        for argv, want in cases:
            with self.subTest(argv), contextlib.redirect_stdout(io.StringIO()), \
                    contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(main(argv), want)


if __name__ == "__main__":
    unittest.main()
