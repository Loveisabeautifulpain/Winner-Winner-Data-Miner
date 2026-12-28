import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

from pipelines.normalize import (
    CONFIG,
    PRIMARY_KEYS,
    SCHEMAS,
    WEAPON_CODES,
    PairError,
    SnapshotError,
    load_pair,
    normalize_snapshot,
    player_key,
    read_table,
)
from pipelines.normalize.bronze import bronze_path, list_keys

REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_match_doc(
    match_id,
    *,
    shard="steam",
    map_name="Erangel_Main",
    mode="squad-fpp",
    match_type="official",
    duration=120,
    created_at="2026-12-01T00:00:00Z",
    rosters=None,
):
    included = []
    if rosters:
        for roster in rosters:
            refs = []
            for person in roster.get("participants", []):
                pid = person["id"]
                refs.append({"type": "participant", "id": pid})
                stats = {}
                if "account_id" in person:
                    stats["playerId"] = person["account_id"]
                if "survival" in person:
                    stats["timeSurvived"] = person["survival"]
                included.append({
                    "type": "participant",
                    "id": pid,
                    "attributes": {"stats": stats},
                })
            r_stats = {}
            if "team_id" in roster:
                r_stats["teamId"] = roster["team_id"]
            if "rank" in roster:
                r_stats["rank"] = roster["rank"]
            included.append({
                "type": "roster",
                "id": roster["id"],
                "attributes": {"stats": r_stats},
                "relationships": {"participants": {"data": refs}},
            })
    attributes = {
        "createdAt": created_at,
        "mapName": map_name,
        "gameMode": mode,
        "matchType": match_type,
        "duration": duration,
    }
    if shard is not None:
        attributes["shardId"] = shard
    return {
        "data": {
            "type": "match",
            "id": match_id,
            "attributes": attributes,
        },
        "included": included,
    }


def _actor(team_id=None, account_id=None, loc=(0, 0, 0)):
    obj = {}
    if team_id is not None:
        obj["teamId"] = team_id
    if account_id is not None:
        obj["accountId"] = account_id
    if isinstance(loc, tuple):
        obj["location"] = {"x": loc[0], "y": loc[1], "z": loc[2]}
    elif isinstance(loc, dict):
        obj["location"] = loc
    else:
        obj["location"] = None
    return obj


def _damage_event(
    ts,
    attacker,
    victim,
    *,
    damage=10,
    category="Damage_Gun",
    weapon="WeapHK416_C",
    include_ts=True,
):
    event = {
        "_T": "LogPlayerTakeDamage",
        "attacker": attacker,
        "victim": victim,
        "damage": damage,
        "damageTypeCategory": category,
        "damageCauserName": weapon,
    }
    if include_ts:
        event["_D"] = ts
    return event


def _write_bronze_pair(
    data_root,
    shard,
    match_id,
    match_doc,
    telemetry_doc,
    *,
    manifest_overrides=None,
    match_raw=None,
    telemetry_raw=None,
    write_telemetry=True,
):
    root = Path(data_root)
    if match_raw is None:
        match_raw = json.dumps(match_doc, separators=(",", ":")).encode("utf-8")
    if telemetry_raw is None:
        telemetry_raw = json.dumps(telemetry_doc, separators=(",", ":")).encode("utf-8")

    manifest = {
        "schema_version": 1,
        "shard": shard,
        "match_id": match_id,
        "fetched_at": "2026-12-01T00:05:00.123456Z",
        "match_bytes": len(match_raw),
        "telemetry_bytes": len(telemetry_raw),
        "match_sha256": hashlib.sha256(match_raw).hexdigest(),
        "telemetry_sha256": hashlib.sha256(telemetry_raw).hexdigest(),
        "telemetry_verification": "asset_link",
        "status": "complete",
    }
    if manifest_overrides:
        manifest.update(manifest_overrides)
    manifest_raw = (json.dumps(manifest, separators=(",", ":")) + "\n").encode("utf-8")

    files = [
        ("matches", match_raw, True),
        ("telemetry", telemetry_raw, write_telemetry),
        ("manifests", manifest_raw, True),
    ]
    for kind, content, should_write in files:
        if not should_write:
            continue
        path = root / "bronze" / kind / shard / f"{match_id}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)


def _tree_digests(root):
    base = Path(root)
    result = {}
    for path in sorted(base.rglob("*")):
        if path.is_file():
            result[path.relative_to(base).as_posix()] = hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
    return result


class TestTask006Acceptance(unittest.TestCase):
    def _assert_quality_invariants(self, quality_rows):
        for row in quality_rows:
            self.assertEqual(
                row["input_count"],
                row["accepted_count"] + row["rejected_count"],
                msg=f"conservation failed for {row}",
            )
            self.assertIs(
                row["eligible"],
                row["accepted_count"] > 0,
                msg=f"eligibility mismatch for {row}",
            )

    def _assert_coverage_entry(
        self,
        entry,
        *,
        input_count,
        accepted_count,
        rejected_count,
        reasons,
        eligible_matches,
    ):
        self.assertEqual(entry["input_count"], input_count)
        self.assertEqual(entry["accepted_count"], accepted_count)
        self.assertEqual(entry["rejected_count"], rejected_count)
        self.assertEqual(
            entry["input_count"],
            entry["accepted_count"] + entry["rejected_count"],
        )
        expected_rate = accepted_count / input_count if input_count else None
        if expected_rate is None:
            self.assertIsNone(entry["rate"])
        else:
            self.assertAlmostEqual(entry["rate"], expected_rate)
        self.assertEqual(entry["reasons"], reasons)
        self.assertEqual(entry["eligible_matches"], eligible_matches)
        self.assertEqual(entry["matches_without_input"], {})

    def _assert_fk_invariants(self, snapshot_path):
        matches_pk = {
            (r["shard"], r["match_id"]) for r in read_table(snapshot_path, "matches")
        }
        teams_pk = {
            (r["shard"], r["match_id"], r["team_id"])
            for r in read_table(snapshot_path, "teams")
        }
        participants = list(read_table(snapshot_path, "participants"))
        player_keys = {
            (r["shard"], r["match_id"], r["player_key"])
            for r in participants
            if r["player_key"] is not None
        }
        events = list(read_table(snapshot_path, "events"))
        events_pk = {
            (r["shard"], r["match_id"], r["event_index"]) for r in events
        }

        for row in read_table(snapshot_path, "teams"):
            self.assertIn((row["shard"], row["match_id"]), matches_pk)
        for row in participants:
            self.assertIn((row["shard"], row["match_id"]), matches_pk)
            if row["team_id"] is not None:
                self.assertIn(
                    (row["shard"], row["match_id"], row["team_id"]), teams_pk
                )
        for row in events:
            self.assertIn((row["shard"], row["match_id"]), matches_pk)
            for col in ("attacker_team", "victim_team"):
                if row[col] is not None:
                    self.assertIn(
                        (row["shard"], row["match_id"], row[col]), teams_pk
                    )
            for col in ("attacker_key", "victim_key"):
                if row[col] is not None:
                    self.assertIn(
                        (row["shard"], row["match_id"], row[col]), player_keys
                    )
        for table, team_cols, key_cols in (
            (
                "damage_events",
                ("attacker_team", "victim_team"),
                ("attacker_key", "victim_key"),
            ),
            ("kill_events", (), ("killer_key", "victim_key", "finisher_key")),
            ("knock_events", (), ("attacker_key", "victim_key")),
            ("revive_events", (), ("reviver_key", "victim_key")),
            ("positions", (), ("player_key",)),
            ("zones", (), ()),
        ):
            for row in read_table(snapshot_path, table):
                self.assertIn(
                    (row["shard"], row["match_id"], row["event_index"]), events_pk
                )
                for col in team_cols:
                    if row[col] is not None:
                        self.assertIn(
                            (row["shard"], row["match_id"], row[col]), teams_pk
                        )
                for col in key_cols:
                    if row[col] is not None:
                        self.assertIn(
                            (row["shard"], row["match_id"], row[col]), player_keys
                        )

    def _assert_no_staging_dirs(self, output_root):
        leftovers = [
            p.name
            for p in Path(output_root).iterdir()
            if p.name.startswith(".staging-")
        ]
        self.assertEqual(leftovers, [])

    def test_ac1_f006_and_q6_ordering_nulls_unknown_conservation(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            out_root = Path(tmp) / "out"

            s14_match = _make_match_doc(
                "f006-s14",
                shard="steam",
                map_name="Erangel_Main",
                mode="squad-fpp",
                duration=95,
                rosters=[
                    {
                        "id": "r1",
                        "team_id": 1,
                        "rank": 1,
                        "participants": [
                            {"id": "p1", "account_id": "account.alpha1", "survival": 90.0}
                        ],
                    },
                    {
                        "id": "r2",
                        "team_id": 2,
                        "rank": 2,
                        "participants": [
                            {"id": "p2", "account_id": "account.beta1", "survival": 60.0}
                        ],
                    },
                    {
                        "id": "r3",
                        "team_id": 3,
                        "rank": 3,
                        "participants": [
                            {"id": "p3", "account_id": "account.gamma1", "survival": 45.0}
                        ],
                    },
                ],
            )
            s14_telemetry = [
                # idx 0: S14 12 CB 90 (9000 cm -> 90 m)
                _damage_event(
                    "2026-12-01T00:00:12Z",
                    _actor(3, "account.gamma1", (0, 0, 0)),
                    _actor(2, "account.beta1", (9000, 0, 0)),
                    damage=10,
                ),
                # idx 1: S14 0 AB 0 (0 cm -> 0 m)
                _damage_event(
                    "2026-12-01T00:00:00Z",
                    _actor(1, "account.alpha1", (0, 0, 0)),
                    _actor(2, "account.beta1", (0, 0, 0)),
                    damage=10,
                ),
                # idx 2: S14 4 BA 30 (3000 cm -> 30 m)
                _damage_event(
                    "2026-12-01T00:00:04Z",
                    _actor(2, "account.beta1", (0, 0, 0)),
                    _actor(1, "account.alpha1", (3000, 0, 0)),
                    damage=10,
                    weapon="WeapAK47_C",
                ),
                # idx 3: missing _D
                _damage_event(
                    None,
                    _actor(1, "account.alpha1", (0, 0, 0)),
                    _actor(2, "account.beta1", (1000, 0, 0)),
                    damage=10,
                    include_ts=False,
                ),
                # idx 4: unknown event type
                {"_T": "LogMysteryCustom", "_D": "2026-12-01T00:00:02Z", "extra": 1},
                # idx 5: null _T
                {"_T": None, "_D": "2026-12-01T00:00:03Z"},
                # idx 6: non-object element
                "corrupt_element",
                # idx 7: LogMatchStart (ties idx 1 at 00:00:00Z -> idx 1 stays before idx 7)
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                # idx 8: LogMatchEnd
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:30Z"},
            ]
            _write_bronze_pair(data_root, "steam", "f006-s14", s14_match, s14_telemetry)

            training_match = _make_match_doc(
                "f006-training",
                shard="steam",
                map_name="Range_Main",
                mode="training",
                match_type="training",
                duration=1800,
                created_at="2026-12-01T01:00:00Z",
                rosters=[],
            )
            training_telemetry = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T01:00:00Z"},
                {
                    "_T": "LogPlayerPosition",
                    "_D": "2026-12-01T01:00:10Z",
                    "character": _actor(1, "account.solo1", (3000, 4000, 500)),
                },
                # CR-006-02: opposing team IDs on empty roster MUST NOT count as combat hit
                _damage_event(
                    "2026-12-01T01:00:20Z",
                    _actor(1, "account.solo1", (3000, 4000, 500)),
                    _actor(2, "account.solo2", (6000, 4000, 500)),
                    damage=25,
                ),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T01:05:00Z"},
            ]
            _write_bronze_pair(
                data_root, "steam", "f006-training", training_match, training_telemetry
            )

            result = normalize_snapshot(data_root, out_root)
            self.assertEqual(result.report["normalized_matches"], 2)
            self.assertEqual(result.report["failed_matches"], 0)

            events = list(read_table(result.path, "events"))
            damages = list(read_table(result.path, "damage_events"))
            rejects = list(read_table(result.path, "rejects"))
            quality = list(read_table(result.path, "quality"))
            matches = list(read_table(result.path, "matches"))
            participants = list(read_table(result.path, "participants"))
            teams = list(read_table(result.path, "teams"))
            positions = list(read_table(result.path, "positions"))

            self._assert_quality_invariants(quality)
            self._assert_fk_invariants(result.path)

            s14_events = [r for r in events if r["match_id"] == "f006-s14"]
            s14_damages = [r for r in damages if r["match_id"] == "f006-s14"]
            s14_rejects = [r for r in rejects if r["match_id"] == "f006-s14"]
            s14_quality = [r for r in quality if r["match_id"] == "f006-s14"]

            # Stable chronological order preserving raw indices
            self.assertEqual([r["event_index"] for r in s14_events], [1, 7, 4, 2, 0, 8])
            self.assertEqual([r["event_index"] for r in s14_damages], [1, 2, 0])
            self.assertEqual([r["victim_x_m"] for r in s14_damages], [0.0, 30.0, 90.0])
            self.assertEqual(
                [r["weapon_id"] for r in s14_damages],
                ["WeapHK416_C", "WeapAK47_C", "WeapHK416_C"],
            )

            # Rejects cover exact dropped raw indices with reasons
            reject_by_idx = {r["event_index"]: r for r in s14_rejects}
            self.assertEqual(set(reject_by_idx.keys()), {3, 5, 6})
            self.assertEqual(reject_by_idx[3]["reason"], "missing_timestamp")
            self.assertEqual(reject_by_idx[5]["reason"], "missing_event_type")
            self.assertEqual(reject_by_idx[6]["reason"], "not_an_object")
            for rej in s14_rejects:
                self.assertEqual(rej["stage"], "event")
                self.assertEqual(
                    rej["raw_path"], bronze_path("telemetry", "steam", "f006-s14")
                )

            # Disjoint partition of all raw indices 0..8
            acc_indices = {r["event_index"] for r in s14_events}
            rej_indices = {r["event_index"] for r in s14_rejects}
            self.assertEqual(acc_indices & rej_indices, set())
            self.assertEqual(acc_indices | rej_indices, set(range(len(s14_telemetry))))

            # Exact conservation per event_type: input = accepted + rejected
            event_q = {
                r["event_type"]: r for r in s14_quality if r["feature"] == "event"
            }
            self.assertEqual(
                {
                    k: (v["input_count"], v["accepted_count"], v["rejected_count"])
                    for k, v in event_q.items()
                },
                {
                    "LogMatchEnd": (1, 1, 0),
                    "LogMatchStart": (1, 1, 0),
                    "LogMysteryCustom": (1, 1, 0),
                    "LogPlayerTakeDamage": (4, 3, 1),
                    "unknown": (2, 0, 2),
                },
            )
            self.assertEqual(sum(v["input_count"] for v in event_q.values()), 9)
            self.assertEqual(sum(v["accepted_count"] for v in event_q.values()), 6)
            self.assertEqual(sum(v["rejected_count"] for v in event_q.values()), 3)

            known_q = {
                r["event_type"]: r for r in s14_quality if r["feature"] == "known_type"
            }
            self.assertFalse(known_q["LogMysteryCustom"]["eligible"])
            self.assertEqual(
                known_q["LogMysteryCustom"]["reason"], "unknown_event_type=1"
            )

            # Training match: structure and events kept, excluded from roster and combat
            match_by_id = {r["match_id"]: r for r in matches}
            self.assertTrue(match_by_id["f006-s14"]["roster_valid"])
            self.assertFalse(match_by_id["f006-training"]["roster_valid"])
            self.assertEqual(match_by_id["f006-training"]["mode"], "training")
            self.assertEqual(match_by_id["f006-training"]["duration_s"], 300.0)

            tr_events = [r for r in events if r["match_id"] == "f006-training"]
            self.assertEqual([r["event_index"] for r in tr_events], [0, 1, 2, 3])
            tr_dmg_ev = tr_events[2]
            self.assertIsNone(tr_dmg_ev["attacker_team"])
            self.assertIsNone(tr_dmg_ev["victim_team"])
            self.assertFalse(tr_dmg_ev["valid_for_combat"])

            tr_damages = [r for r in damages if r["match_id"] == "f006-training"]
            self.assertEqual(len(tr_damages), 1)
            self.assertEqual(tr_damages[0]["event_index"], 2)
            self.assertIsNone(tr_damages[0]["attacker_team"])
            self.assertIsNone(tr_damages[0]["victim_team"])
            self.assertEqual(tr_damages[0]["victim_x_m"], 60.0)

            self.assertEqual(
                len([r for r in participants if r["match_id"] == "f006-training"]), 0
            )
            self.assertEqual(
                len([r for r in teams if r["match_id"] == "f006-training"]), 0
            )
            self.assertEqual(len(positions), 1)
            self.assertEqual(
                (positions[0]["x_m"], positions[0]["y_m"], positions[0]["z_m"]),
                (30.0, 40.0, 5.0),
            )

            tr_q = {
                (r["feature"], r["event_type"]): r
                for r in quality
                if r["match_id"] == "f006-training"
            }
            self.assertFalse(tr_q[("roster", "*")]["eligible"])
            self.assertEqual(
                tr_q[("roster", "*")]["reason"], "empty_participants,empty_rosters"
            )
            self.assertFalse(tr_q[("bot", "*")]["eligible"])
            self.assertFalse(tr_q[("combat", "LogPlayerTakeDamage")]["eligible"])
            self.assertEqual(
                tr_q[("combat", "LogPlayerTakeDamage")]["reason"], "roster_invalid=1"
            )
            self.assertEqual(
                tr_q[("attacker_team", "LogPlayerTakeDamage")]["reason"],
                "roster_invalid=1",
            )
            self.assertEqual(
                tr_q[("victim_team", "LogPlayerTakeDamage")]["reason"],
                "roster_invalid=1",
            )

            groups = {g["mode"]: g for g in result.report["groups"]}
            self.assertEqual(groups["training"]["match_count"], 1)
            self.assertEqual(groups["training"]["roster_valid_matches"], 0)
            self.assertEqual(groups["training"]["input_events"], 4)
            self.assertEqual(groups["training"]["hits"]["total"], 0)
            self.assertEqual(groups["squad-fpp"]["match_count"], 1)
            self.assertEqual(groups["squad-fpp"]["roster_valid_matches"], 1)
            self.assertEqual(groups["squad-fpp"]["hits"]["total"], 3)

    def test_ac2_utc_cm_ties_and_phase_boundaries(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            out_root = Path(tmp) / "out"

            rosters = [
                {
                    "id": "r1",
                    "team_id": 1,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.p1", "survival": 60.0}
                    ],
                },
                {
                    "id": "r2",
                    "team_id": 2,
                    "rank": 2,
                    "participants": [
                        {"id": "p2", "account_id": "account.p2", "survival": 50.0}
                    ],
                },
            ]
            m1 = _make_match_doc(
                "ac2-phases",
                map_name="Erangel_Main",
                mode="squad-fpp",
                duration=60,
                created_at="2026-12-01T07:00:00+07:00",
                rosters=rosters,
            )
            t1 = [
                # idx 0: T=10.5s (+07:00), tie with idx 3 (PhaseChange 1) but index 0 < 3 -> MUST stay unknown
                _damage_event(
                    "2026-12-01T07:00:10.500+07:00",
                    _actor(1, "account.p1", (0, -0.0, 0)),
                    _actor(2, "account.p2", (3000, 6000, 150)),
                ),
                # idx 1: T=20s PhaseChange 2 placed early in raw array -> MUST NOT leak backward
                {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:20Z", "phase": 2},
                # idx 2: T=5s before any phase -> unknown
                _damage_event(
                    "2026-12-01T00:00:05Z",
                    _actor(1, "account.p1", (1000, 1000, 0)),
                    _actor(2, "account.p2", (2000, 2000, 0)),
                ),
                # idx 3: T=10.5s PhaseChange 1
                {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:10.5Z", "phase": 1},
                # idx 4: T=10.5s (+02:00), tie with idx 3 and index 4 > 3 -> gets phase "1"
                _damage_event(
                    "2026-12-01T02:00:10.50+02:00",
                    _actor(2, "account.p2", (100, 200, 0)),
                    _actor(1, "account.p1", (3000, 0, 0)),
                ),
                # idx 5: T=15.000123456s -> sub-second precision, phase "1"
                _damage_event(
                    "2026-12-01T00:00:15.000123456Z",
                    _actor(1, "account.p1", (100, 100, 0)),
                    _actor(2, "account.p2", (4000, 0, 0)),
                ),
                # idx 6: T=20s, tie with idx 1 (PhaseChange 2) and index 6 > 1 -> gets phase "2"
                _damage_event(
                    "2026-12-01T00:00:20Z",
                    _actor(1, "account.p1", (100, 100, 0)),
                    _actor(2, "account.p2", (5000, 0, 0)),
                ),
                # idx 7: T=25s invalid phase marker -> resets to unknown
                {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:25Z", "phase": None},
                # idx 8: T=26s after invalid marker -> unknown
                _damage_event(
                    "2026-12-01T00:00:26Z",
                    _actor(1, "account.p1", (100, 100, 0)),
                    _actor(2, "account.p2", (6000, 0, 0)),
                ),
                # idx 9: T=15.000123456s tie with idx 5, victim location is None (null != 0, kept!)
                _damage_event(
                    "2026-12-01T00:00:15.000123456Z",
                    _actor(1, "account.p1", (100, 100, 0)),
                    _actor(2, "account.p2", None),
                ),
                # idx 10: T=16s victim outside Erangel_Main (816000 cm) -> null coords + outside_map
                _damage_event(
                    "2026-12-01T00:00:16Z",
                    _actor(1, "account.p1", (100, 100, 0)),
                    _actor(2, "account.p2", (900000, 3000, 100)),
                ),
                # idx 11: T=21s zone in phase 2, cm -> m
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01T00:00:21Z",
                    "gameState": {
                        "safetyZonePosition": {"x": 400000, "y": 400000, "z": 0},
                        "safetyZoneRadius": 150000,
                    },
                },
            ]
            _write_bronze_pair(data_root, "steam", "ac2-phases", m1, t1)

            # Match without any LogPhaseChange -> every event phase is "unknown"
            m2 = _make_match_doc(
                "ac2-nophase", map_name="Erangel_Main", mode="squad-fpp", rosters=rosters
            )
            t2 = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                _damage_event(
                    "2026-12-01T00:00:05Z",
                    _actor(1, "account.p1", (0, 0, 0)),
                    _actor(2, "account.p2", (3000, 0, 0)),
                ),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(data_root, "steam", "ac2-nophase", m2, t2)

            result = normalize_snapshot(data_root, out_root)
            events = [
                r for r in read_table(result.path, "events") if r["match_id"] == "ac2-phases"
            ]
            matches = {r["match_id"]: r for r in read_table(result.path, "matches")}
            zones = [
                r for r in read_table(result.path, "zones") if r["match_id"] == "ac2-phases"
            ]
            quality = list(read_table(result.path, "quality"))
            self._assert_quality_invariants(quality)
            self._assert_fk_invariants(result.path)

            # Match created_at converted from +07:00 to UTC Z
            self.assertEqual(matches["ac2-phases"]["created_at"], "2026-12-01T00:00:00Z")

            # Exact sorted order and phase boundaries without future leakage
            self.assertEqual(
                [r["event_index"] for r in events],
                [2, 0, 3, 4, 5, 9, 10, 1, 6, 11, 7, 8],
            )
            self.assertEqual(
                [r["phase"] for r in events],
                [
                    "unknown",
                    "unknown",
                    "1",
                    "1",
                    "1",
                    "1",
                    "1",
                    "2",
                    "2",
                    "2",
                    "unknown",
                    "unknown",
                ],
            )

            by_idx = {r["event_index"]: r for r in events}
            # UTC normalization + cm -> m + no negative zero
            self.assertEqual(by_idx[0]["raw_time"], "2026-12-01T07:00:10.500+07:00")
            self.assertEqual(by_idx[0]["event_at"], "2026-12-01T00:00:10.500Z")
            self.assertEqual(by_idx[0]["victim_x_m"], 30.0)
            self.assertEqual(by_idx[0]["victim_y_m"], 60.0)
            self.assertEqual(by_idx[0]["attacker_y_m"], 0.0)
            self.assertGreater(math.copysign(1.0, by_idx[0]["attacker_y_m"]), 0.0)

            self.assertEqual(by_idx[4]["raw_time"], "2026-12-01T02:00:10.50+02:00")
            self.assertEqual(by_idx[4]["event_at"], "2026-12-01T00:00:10.50Z")
            self.assertEqual(by_idx[5]["event_at"], "2026-12-01T00:00:15.000123456Z")

            # Null location != 0, still valid_for_combat
            self.assertIsNone(by_idx[9]["victim_x_m"])
            self.assertIsNone(by_idx[9]["victim_y_m"])
            self.assertTrue(by_idx[9]["valid_for_combat"])

            # Out-of-map coordinates nulled and reported in both finite and map-verified features
            self.assertIsNone(by_idx[10]["victim_x_m"])
            self.assertIsNone(by_idx[10]["victim_y_m"])
            q_ac2 = {
                (r["feature"], r["event_type"]): r
                for r in quality
                if r["match_id"] == "ac2-phases"
            }
            vloc_q = q_ac2[("victim_location", "LogPlayerTakeDamage")]
            vmap_q = q_ac2[("victim_location_in_map", "LogPlayerTakeDamage")]
            self.assertIn("outside_map=1", vloc_q["reason"])
            self.assertIn("missing_location=1", vloc_q["reason"])
            self.assertEqual(vmap_q["accepted_count"], vloc_q["accepted_count"])
            self.assertEqual(vmap_q["reason"], vloc_q["reason"])

            # Zone cm -> m conversion and map-verified status
            zone_by_idx = {r["event_index"]: r for r in zones}
            self.assertEqual(zone_by_idx[11]["phase"], "2")
            self.assertEqual(zone_by_idx[11]["center_x_m"], 4000.0)
            self.assertEqual(zone_by_idx[11]["center_y_m"], 4000.0)
            self.assertEqual(zone_by_idx[11]["radius_m"], 1500.0)
            self.assertTrue(q_ac2[("zone", "LogGameStatePeriodic")]["eligible"])
            self.assertTrue(
                q_ac2[("zone_location_in_map", "LogGameStatePeriodic")]["eligible"]
            )

            # Match without phase markers -> all unknown and phase ineligible
            nophase_events = [
                r
                for r in read_table(result.path, "events")
                if r["match_id"] == "ac2-nophase"
            ]
            self.assertTrue(all(r["phase"] == "unknown" for r in nophase_events))
            nophase_q = [
                r
                for r in quality
                if r["match_id"] == "ac2-nophase" and r["feature"] == "phase"
            ]
            self.assertTrue(nophase_q)
            self.assertTrue(all(not r["eligible"] for r in nophase_q))

    def test_same_match_id_across_shards_and_team_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            out_root = Path(tmp) / "out"

            specs = [
                ("steam", "shared-m1", "Erangel_Main", "squad-fpp", 10.0, 1, "account.s_opp"),
                ("tournament", "shared-m1", "Desert_Main", "squad", 25.0, None, "account.t_opp"),
                ("kakao", "shared-m1", "Tiger_Main", "squad", 15.0, None, "account.k_opp"),
                ("steam", "steam-m2", "Savage_Main", "squad-fpp", 40.0, 2, "account.s2_opp"),
            ]
            for shard, mid, map_name, mode, dmg, phase_num, opp_acc in specs:
                rosters = [
                    {
                        "id": "r1",
                        "team_id": 1,
                        "rank": 1,
                        "participants": [
                            {"id": "p1", "account_id": "account.shared_user", "survival": 80.0}
                        ],
                    },
                    {
                        "id": "r2",
                        "team_id": 2,
                        "rank": 2,
                        "participants": [
                            {"id": "p2", "account_id": opp_acc, "survival": 60.0}
                        ],
                    },
                ]
                m_doc = _make_match_doc(
                    mid, shard=shard, map_name=map_name, mode=mode, rosters=rosters
                )
                tel = [{"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"}]
                if phase_num is not None:
                    tel.append(
                        {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:01Z", "phase": phase_num}
                    )
                tel.append(
                    _damage_event(
                        "2026-12-01T00:00:05Z",
                        _actor(1, "account.shared_user", (0, 0, 0)),
                        _actor(2, opp_acc, (3000, 0, 0)),
                        damage=dmg,
                    )
                )
                tel.append({"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"})
                _write_bronze_pair(data_root, shard, mid, m_doc, tel)

            result = normalize_snapshot(data_root, out_root)
            self._assert_fk_invariants(result.path)
            matches = list(read_table(result.path, "matches"))
            teams = list(read_table(result.path, "teams"))
            participants = list(read_table(result.path, "participants"))
            events = list(read_table(result.path, "events"))

            # Sorted distinct (shard, match_id) keys
            self.assertEqual(
                [(r["shard"], r["match_id"]) for r in matches],
                [
                    ("kakao", "shared-m1"),
                    ("steam", "shared-m1"),
                    ("steam", "steam-m2"),
                    ("tournament", "shared-m1"),
                ],
            )
            src_by_key = {(r["shard"], r["match_id"]): r["source_type"] for r in matches}
            self.assertEqual(src_by_key[("steam", "shared-m1")], "steam")
            self.assertEqual(src_by_key[("tournament", "shared-m1")], "tournament")
            self.assertEqual(src_by_key[("kakao", "shared-m1")], "unknown")

            # Teams isolated per (shard, match_id): 2 teams x 4 matches = 8 rows
            self.assertEqual(len(teams), 8)
            team_keys = [(r["shard"], r["match_id"], r["team_id"]) for r in teams]
            self.assertEqual(len(set(team_keys)), 8)

            # Same account across shards produces distinct player_key per shard
            p1_keys = {
                (r["shard"], r["match_id"]): r["player_key"]
                for r in participants
                if r["participant_id"] == "p1"
            }
            self.assertEqual(
                p1_keys[("steam", "shared-m1")],
                player_key("steam", "account.shared_user"),
            )
            self.assertEqual(
                p1_keys[("steam", "shared-m1")],
                p1_keys[("steam", "steam-m2")],
            )
            self.assertNotEqual(
                p1_keys[("steam", "shared-m1")],
                p1_keys[("tournament", "shared-m1")],
            )
            self.assertNotEqual(
                p1_keys[("steam", "shared-m1")],
                p1_keys[("kakao", "shared-m1")],
            )

            # No damage or phase cross-contamination across matches or shards
            dmg_by_match = {
                (r["shard"], r["match_id"]): (r["damage"], r["phase"])
                for r in events
                if r["event_type"] == "LogPlayerTakeDamage"
            }
            self.assertEqual(
                dmg_by_match,
                {
                    ("steam", "shared-m1"): (10.0, "1"),
                    ("tournament", "shared-m1"): (25.0, "unknown"),
                    ("kakao", "shared-m1"): (15.0, "unknown"),
                    ("steam", "steam-m2"): (40.0, "2"),
                },
            )

            # Raw account IDs never appear in any published output file
            for path in result.path.rglob("*"):
                if path.is_file():
                    content = path.read_text(encoding="utf-8")
                    self.assertNotIn("account.shared_user", content)
                    self.assertNotIn("account.s_opp", content)
                    self.assertNotIn("account.t_opp", content)

    def test_checksum_errors_and_manifest_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            out_root = Path(tmp) / "out"

            rosters = [
                {
                    "id": "r1",
                    "team_id": 1,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.good1", "survival": 90.0}
                    ],
                },
            ]
            good_m = _make_match_doc("good-1", rosters=rosters)
            good_t = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(data_root, "steam", "good-1", good_m, good_t)

            # 1. Match checksum mismatch with same byte length
            m_sha = _make_match_doc("bad-match-sha", rosters=rosters)
            orig_bytes = json.dumps(m_sha, separators=(",", ":")).encode("utf-8")
            tampered_bytes = orig_bytes.replace(b"Erangel_Main", b"Erangel_MaiX")
            self.assertEqual(len(orig_bytes), len(tampered_bytes))
            _write_bronze_pair(
                data_root,
                "steam",
                "bad-match-sha",
                m_sha,
                good_t,
                match_raw=tampered_bytes,
                manifest_overrides={
                    "match_bytes": len(orig_bytes),
                    "match_sha256": hashlib.sha256(orig_bytes).hexdigest(),
                },
            )

            # 2. Telemetry checksum mismatch
            _write_bronze_pair(
                data_root,
                "steam",
                "bad-tel-sha",
                _make_match_doc("bad-tel-sha", rosters=rosters),
                good_t,
                manifest_overrides={"telemetry_sha256": "0" * 64},
            )

            # 3. Manifest with non-complete status
            _write_bronze_pair(
                data_root,
                "steam",
                "bad-status",
                _make_match_doc("bad-status", rosters=rosters),
                good_t,
                manifest_overrides={"status": "partial"},
            )

            # 4. Manifest with Go zero time fetched_at
            _write_bronze_pair(
                data_root,
                "steam",
                "bad-zero-time",
                _make_match_doc("bad-zero-time", rosters=rosters),
                good_t,
                manifest_overrides={"fetched_at": "0001-01-01T00:00:00Z"},
            )

            # 5. Valid checksums, mismatched internal data.id
            _write_bronze_pair(
                data_root,
                "steam",
                "bad-internal-id",
                _make_match_doc("wrong-id", rosters=rosters),
                good_t,
            )

            # 6. Missing telemetry file
            _write_bronze_pair(
                data_root,
                "steam",
                "missing-tel",
                _make_match_doc("missing-tel", rosters=rosters),
                good_t,
                write_telemetry=False,
            )

            # Unsafe manifest filename ignored and counted
            unsafe_path = data_root / "bronze" / "manifests" / "steam" / "bad.name.json"
            unsafe_path.write_text("{}", encoding="utf-8")

            # Direct load_pair verification
            with self.assertRaises(PairError) as cm_match:
                load_pair(data_root, "steam", "bad-match-sha")
            self.assertEqual(
                (cm_match.exception.stage, cm_match.exception.reason),
                ("match", "match_checksum_mismatch"),
            )

            with self.assertRaises(PairError) as cm_tel:
                load_pair(data_root, "steam", "bad-tel-sha")
            self.assertEqual(
                (cm_tel.exception.stage, cm_tel.exception.reason),
                ("telemetry", "telemetry_checksum_mismatch"),
            )

            with self.assertRaises(ValueError):
                load_pair(data_root, "steam", "bad.name")

            result = normalize_snapshot(data_root, out_root)
            self.assertEqual(result.manifest["ignored_unsafe_names"], 1)
            self.assertEqual(result.report["input_matches"], 7)
            self.assertEqual(result.report["normalized_matches"], 1)
            self.assertEqual(result.report["failed_matches"], 6)

            matches = list(read_table(result.path, "matches"))
            self.assertEqual([r["match_id"] for r in matches], ["good-1"])

            rejects = list(read_table(result.path, "rejects"))
            self.assertEqual(len(rejects), 6)
            rej_map = {
                r["match_id"]: (r["event_index"], r["stage"], r["reason"])
                for r in rejects
            }
            self.assertEqual(
                rej_map,
                {
                    "bad-match-sha": (None, "match", "match_checksum_mismatch"),
                    "bad-tel-sha": (None, "telemetry", "telemetry_checksum_mismatch"),
                    "bad-status": (None, "manifest", "manifest_invalid"),
                    "bad-zero-time": (None, "manifest", "manifest_invalid"),
                    "bad-internal-id": (None, "match", "match_id_mismatch"),
                    "missing-tel": (None, "telemetry", "telemetry_missing"),
                },
            )

            quality = list(read_table(result.path, "quality"))
            self._assert_quality_invariants(quality)
            pair_q = [r for r in quality if r["feature"] == "pair"]
            self.assertEqual(len(pair_q), 6)
            for row in pair_q:
                self.assertFalse(row["eligible"])
                self.assertEqual(
                    (row["input_count"], row["accepted_count"], row["rejected_count"]),
                    (1, 0, 1),
                )

    def test_ac3_quality_eligibility_bot_duration_and_count_by_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            out_root = Path(tmp) / "out"

            # 1. squad-fpp #1: prefixes (account., ai., custom.) MUST NOT classify bot/human (CR-006-01),
            #    duplicate playerId, duration delta, combat & unlinked team reasons
            m_sf1 = _make_match_doc(
                "m-sf-1",
                mode="squad-fpp",
                match_type="official",
                duration=125,
                rosters=[
                    {
                        "id": "r1",
                        "team_id": 1,
                        "rank": 1,
                        "participants": [
                            {"id": "p1", "account_id": "account.h1", "survival": 120.0},
                            {"id": "p4", "account_id": "account.dup", "survival": 100.0},
                        ],
                    },
                    {
                        "id": "r2",
                        "team_id": 2,
                        "rank": 2,
                        "participants": [
                            {"id": "p2", "account_id": "ai.b1", "survival": 90.0},
                            {"id": "p5", "account_id": "account.dup", "survival": 80.0},
                        ],
                    },
                    {
                        "id": "r3",
                        "team_id": 3,
                        "rank": 3,
                        "participants": [
                            {"id": "p3", "account_id": "custom.u1", "survival": 70.0},
                        ],
                    },
                ],
            )
            t_sf1 = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                # Valid opposing hit involving ai. prefix (still unknown kind)
                _damage_event(
                    "2026-12-01T00:00:05Z",
                    _actor(1, "account.h1", (1000, 1000, 0)),
                    _actor(2, "ai.b1", (3000, 1000, 0)),
                    damage=15,
                ),
                # Valid opposing hit involving account. prefix (still unknown kind)
                _damage_event(
                    "2026-12-01T00:00:06Z",
                    _actor(1, "account.h1", (1000, 1000, 0)),
                    _actor(2, "account.dup", (3000, 1000, 0)),
                    damage=20,
                ),
                # Valid opposing hit involving custom. prefix (unknown kind)
                _damage_event(
                    "2026-12-01T00:00:07Z",
                    _actor(1, "account.h1", (1000, 1000, 0)),
                    _actor(3, "custom.u1", (3000, 1000, 0)),
                    damage=12,
                ),
                # Friendly fire
                _damage_event(
                    "2026-12-01T00:00:08Z",
                    _actor(1, "account.h1", (1000, 1000, 0)),
                    _actor(1, "account.dup", (2000, 1000, 0)),
                    damage=10,
                ),
                # Environment damage
                _damage_event(
                    "2026-12-01T00:00:09Z",
                    _actor(1, "account.h1", (1000, 1000, 0)),
                    _actor(2, "ai.b1", (2000, 1000, 0)),
                    damage=10,
                    category="Damage_BlueZone",
                ),
                # Zero damage
                _damage_event(
                    "2026-12-01T00:00:10Z",
                    _actor(1, "account.h1", (1000, 1000, 0)),
                    _actor(2, "ai.b1", (2000, 1000, 0)),
                    damage=0,
                ),
                # Attacker team 99 not in valid roster -> attacker_team nulled (CR-006-02)
                _damage_event(
                    "2026-12-01T00:00:11Z",
                    _actor(99, "account.h1", (1000, 1000, 0)),
                    _actor(2, "ai.b1", (2000, 1000, 0)),
                    damage=10,
                ),
                # Invalid timestamp (no timezone)
                _damage_event(
                    "2026-12-01 00:00:12",
                    _actor(1, "account.h1", (1000, 1000, 0)),
                    _actor(2, "ai.b1", (2000, 1000, 0)),
                    damage=10,
                ),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:02:00Z"},
            ]
            _write_bronze_pair(data_root, "steam", "m-sf-1", m_sf1, t_sf1)

            # 2. squad-fpp #2: missing LogMatchEnd -> unverified duration
            simple_rosters = [
                {
                    "id": "r1",
                    "team_id": 1,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.s2a", "survival": 50.0}
                    ],
                },
                {
                    "id": "r2",
                    "team_id": 2,
                    "rank": 2,
                    "participants": [
                        {"id": "p2", "account_id": "account.s2b", "survival": 40.0}
                    ],
                },
            ]
            m_sf2 = _make_match_doc(
                "m-sf-2",
                mode="squad-fpp",
                match_type="official",
                duration=600,
                rosters=simple_rosters,
            )
            t_sf2 = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                {
                    "_T": "LogPlayerPosition",
                    "_D": "2026-12-01T00:00:10Z",
                    "character": _actor(1, "account.s2a", (3000, 3000, 0)),
                },
            ]
            _write_bronze_pair(data_root, "steam", "m-sf-2", m_sf2, t_sf2)

            # 3. squad: reversed Start/End (End before Start)
            m_sq = _make_match_doc(
                "m-sq-rev",
                mode="squad",
                match_type="official",
                duration=100,
                rosters=simple_rosters,
            )
            t_sq = [
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:00:10Z"},
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:20Z"},
            ]
            _write_bronze_pair(data_root, "steam", "m-sq-rev", m_sq, t_sq)

            # 4. training: empty roster
            m_tr = _make_match_doc(
                "m-tr-empty",
                mode="training",
                match_type="training",
                duration=300,
                rosters=[],
            )
            t_tr = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:05:00Z"},
            ]
            _write_bronze_pair(data_root, "steam", "m-tr-empty", m_tr, t_tr)

            # 5. airoyale: dedicated reporting, ID prefixes still unverified -> kind unknown
            m_ai = _make_match_doc(
                "m-ai-1",
                mode="airoyale",
                match_type="airoyale",
                duration=300,
                rosters=[
                    {
                        "id": "r1",
                        "team_id": 1,
                        "rank": 1,
                        "participants": [
                            {"id": "p1", "account_id": "account.ar1", "survival": 300.0}
                        ],
                    },
                    {
                        "id": "r2",
                        "team_id": 2,
                        "rank": 2,
                        "participants": [
                            {"id": "p2", "account_id": "ai.ar_bot", "survival": 120.0}
                        ],
                    },
                ],
            )
            t_ai = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                _damage_event(
                    "2026-12-01T00:00:05Z",
                    _actor(1, "account.ar1", (1000, 1000, 0)),
                    _actor(2, "ai.ar_bot", (4000, 1000, 0)),
                    damage=30,
                ),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:05:00Z"},
            ]
            _write_bronze_pair(data_root, "steam", "m-ai-1", m_ai, t_ai)

            result = normalize_snapshot(data_root, out_root)
            matches = list(read_table(result.path, "matches"))
            participants = list(read_table(result.path, "participants"))
            events = list(read_table(result.path, "events"))
            quality = list(read_table(result.path, "quality"))
            self._assert_quality_invariants(quality)
            self._assert_fk_invariants(result.path)

            # Independent count by mode matches both Silver matches and quality_report groups
            expected_modes = {"squad-fpp": 2, "squad": 1, "training": 1, "airoyale": 1}
            self.assertEqual(Counter(r["mode"] for r in matches), expected_modes)
            report_modes = Counter()
            for grp in result.report["groups"]:
                report_modes[grp["mode"]] += grp["match_count"]
            self.assertEqual(report_modes, expected_modes)

            # Duration reconciliation & delta
            dur_by_id = {d["match_id"]: d for d in result.report["durations"]}
            self.assertEqual(dur_by_id["m-sf-1"]["start_end_s"], 120.0)
            self.assertEqual(dur_by_id["m-sf-1"]["source_duration_s"], 125.0)
            self.assertEqual(dur_by_id["m-sf-1"]["delta_s"], -5.0)
            self.assertEqual(dur_by_id["m-sf-1"]["duration_source"], "telemetry_start_end")

            self.assertIsNone(dur_by_id["m-sf-2"]["start_end_s"])
            self.assertEqual(dur_by_id["m-sf-2"]["duration_source"], "match_attributes")
            self.assertEqual(dur_by_id["m-sf-2"]["reason"], "start_end_unverified")

            match_by_id = {r["match_id"]: r for r in matches}
            self.assertIsNone(match_by_id["m-sq-rev"]["start_at"])
            self.assertIsNone(match_by_id["m-sq-rev"]["end_at"])
            self.assertEqual(match_by_id["m-sq-rev"]["duration_source"], "match_attributes")

            q_idx = {(r["match_id"], r["feature"], r["event_type"]): r for r in quality}
            self.assertTrue(q_idx[("m-sf-1", "duration", "*")]["eligible"])
            self.assertFalse(q_idx[("m-sf-2", "duration", "*")]["eligible"])
            self.assertFalse(q_idx[("m-sf-2", "end", "*")]["eligible"])
            self.assertEqual(q_idx[("m-sf-2", "end", "*")]["reason"], "missing_end=1")
            self.assertFalse(q_idx[("m-sq-rev", "start", "*")]["eligible"])
            self.assertEqual(
                q_idx[("m-sq-rev", "start", "*")]["reason"], "end_not_after_start=1"
            )
            self.assertEqual(
                q_idx[("m-sq-rev", "end", "*")]["reason"], "end_not_after_start=1"
            )

            # Combat eligibility & exact reasons on m-sf-1
            combat_q = q_idx[("m-sf-1", "combat", "LogPlayerTakeDamage")]
            self.assertTrue(combat_q["eligible"])
            self.assertEqual(
                (combat_q["input_count"], combat_q["accepted_count"], combat_q["rejected_count"]),
                (8, 3, 5),
            )
            self.assertEqual(
                combat_q["reason"],
                "attacker_team_unknown=1;environment=1;event_rejected=1;same_team=1;zero_damage=1",
            )
            self.assertEqual(
                q_idx[("m-sf-1", "attacker_team", "LogPlayerTakeDamage")]["reason"],
                "team_not_in_roster=1",
            )
            team99_ev = [
                r
                for r in events
                if r["match_id"] == "m-sf-1" and r["event_index"] == 7
            ][0]
            self.assertIsNone(team99_ev["attacker_team"])
            self.assertEqual(team99_ev["victim_team"], "2")
            self.assertFalse(team99_ev["valid_for_combat"])

            # Ambiguous player_key isolated, and ID prefixes NEVER classify bot/human (CR-006-01)
            sf1_parts = {
                r["participant_id"]: r
                for r in participants
                if r["match_id"] == "m-sf-1"
            }
            self.assertIsNone(sf1_parts["p4"]["player_key"])
            self.assertIsNone(sf1_parts["p5"]["player_key"])
            self.assertTrue(all(p["kind"] == "unknown" for p in sf1_parts.values()))
            self.assertEqual(
                q_idx[("m-sf-1", "player_key", "*")]["reason"], "ambiguous_player=2"
            )
            bot_q = q_idx[("m-sf-1", "bot", "*")]
            self.assertFalse(bot_q["eligible"])
            self.assertEqual(
                (bot_q["input_count"], bot_q["accepted_count"], bot_q["rejected_count"]),
                (5, 0, 5),
            )
            self.assertEqual(bot_q["reason"], "unknown_kind=5")

            # Bot sensitivity: unmeasurable when all hits involve unknown kind -> null, never 1.0
            sf_grp = [g for g in result.report["groups"] if g["mode"] == "squad-fpp"][0]
            self.assertEqual(
                sf_grp["participants"], {"human": 0, "bot": 0, "unknown": 7}
            )
            self.assertEqual(
                sf_grp["hits"],
                {
                    "total": 3,
                    "with_known_bot": 0,
                    "with_unknown_kind": 3,
                    "without_known_bot": None,
                    "without_known_bot_rate": None,
                },
            )
            self.assertEqual(
                result.report["airoyale"],
                {
                    "match_count": 1,
                    "participants": {"human": 0, "bot": 0, "unknown": 2},
                    "hits": {
                        "total": 1,
                        "with_known_bot": 0,
                        "with_unknown_kind": 1,
                        "without_known_bot": None,
                        "without_known_bot_rate": None,
                    },
                },
            )

    def test_ac4_deterministic_reprocessing_and_cli(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            out_a = Path(tmp) / "out_a"
            out_b = Path(tmp) / "out_b"
            out_cli = Path(tmp) / "out_cli"

            rosters = [
                {
                    "id": "r1",
                    "team_id": 1,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.det1", "survival": 90.0}
                    ],
                },
                {
                    "id": "r2",
                    "team_id": 2,
                    "rank": 2,
                    "participants": [
                        {"id": "p2", "account_id": "account.det2", "survival": 60.0}
                    ],
                },
            ]
            for mid in ("m-det-2", "m-det-1"):
                m_doc = _make_match_doc(mid, rosters=rosters)
                t_doc = [
                    {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                    _damage_event(
                        "2026-12-01T00:00:05Z",
                        _actor(1, "account.det1", (0, 0, 0)),
                        _actor(2, "account.det2", (3000, 0, 0)),
                    ),
                    {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:30Z"},
                ]
                _write_bronze_pair(data_root, "steam", mid, m_doc, t_doc)

            bronze_before = _tree_digests(data_root / "bronze")

            r1 = normalize_snapshot(
                data_root,
                out_a,
                keys=[("steam", "m-det-2"), ("steam", "m-det-1")],
                run_id="run_01",
            )
            self.assertFalse(r1.reused)
            self.assertEqual(r1.manifest["config"], CONFIG)

            # Rerun into same output with reversed keys -> reused, same ID
            r2 = normalize_snapshot(
                data_root,
                out_a,
                keys=[("steam", "m-det-1"), ("steam", "m-det-2")],
                run_id="run_01",
            )
            self.assertTrue(r2.reused)
            self.assertEqual(r1.snapshot_id, r2.snapshot_id)

            # Rerun into separate output directory -> byte-for-byte identical
            r3 = normalize_snapshot(data_root, out_b, run_id="run_01")
            self.assertFalse(r3.reused)
            self.assertEqual(r1.snapshot_id, r3.snapshot_id)
            self.assertEqual(_tree_digests(r1.path), _tree_digests(r3.path))

            # Bronze strictly untouched
            self.assertEqual(bronze_before, _tree_digests(data_root / "bronze"))

            # Schema column order and primary key uniqueness on every table
            for table, schema in SCHEMAS.items():
                expected_cols = [col for col, _, _ in schema]
                rows = list(read_table(r1.path, table))
                pk_cols = PRIMARY_KEYS[table]
                seen = set()
                for row in rows:
                    self.assertEqual(list(row.keys()), expected_cols)
                    pk = tuple(row[col] for col in pk_cols)
                    self.assertNotIn(pk, seen, msg=f"duplicate PK in {table}: {pk}")
                    seen.add(pk)

            # CLI end-to-end checks
            env = {
                **os.environ,
                "PYTHONPATH": str(REPO_ROOT),
                "PYTHONDONTWRITEBYTECODE": "1",
            }
            cmd_ok = [
                sys.executable,
                "-B",
                "-m",
                "pipelines.normalize",
                "--data-root",
                str(data_root),
                "--output",
                str(out_cli),
                "--run-id",
                "run_01",
            ]
            proc_ok = subprocess.run(
                cmd_ok, cwd=str(REPO_ROOT), env=env, capture_output=True, text=True
            )
            self.assertEqual(proc_ok.returncode, 0, msg=proc_ok.stderr)
            payload = json.loads(proc_ok.stdout)
            self.assertEqual(payload["snapshot_id"], r1.snapshot_id)
            self.assertEqual(payload["normalized_matches"], 2)
            self.assertEqual(payload["failed_matches"], 0)
            self.assertFalse(payload["reused"])

            # CLI exit 2 when output is inside a Git work tree or inside Bronze
            fake_git = Path(tmp) / "fake_repo"
            (fake_git / ".git").mkdir(parents=True)
            proc_git = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "pipelines.normalize",
                    "--data-root",
                    str(data_root),
                    "--output",
                    str(fake_git / "out"),
                ],
                cwd=str(REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc_git.returncode, 2)

            proc_bronze = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "pipelines.normalize",
                    "--data-root",
                    str(data_root),
                    "--output",
                    str(data_root / "bronze" / "sub"),
                ],
                cwd=str(REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc_bronze.returncode, 2)

            # CLI exit 2 on empty Bronze
            empty_root = Path(tmp) / "empty_data"
            empty_root.mkdir()
            proc_empty = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "pipelines.normalize",
                    "--data-root",
                    str(empty_root),
                    "--output",
                    str(Path(tmp) / "out_empty"),
                ],
                cwd=str(REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc_empty.returncode, 2)

            # CLI exit 1 when snapshot publishes with a checksum failure
            _write_bronze_pair(
                data_root,
                "steam",
                "m-corrupt",
                _make_match_doc("m-corrupt", rosters=rosters),
                [{"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"}],
                manifest_overrides={"telemetry_sha256": "f" * 64},
            )
            proc_partial = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "pipelines.normalize",
                    "--data-root",
                    str(data_root),
                    "--output",
                    str(Path(tmp) / "out_partial"),
                ],
                cwd=str(REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc_partial.returncode, 1, msg=proc_partial.stderr)
            partial_payload = json.loads(proc_partial.stdout)
            self.assertEqual(partial_payload["normalized_matches"], 2)
            self.assertEqual(partial_payload["failed_matches"], 1)

    def test_independent_counterexamples_and_redaction(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            out_root = Path(tmp) / "out"

            # Counterexamples 1 & 2: kill position != knock position, JSON booleans refused
            rosters = [
                {
                    "id": "r1",
                    "team_id": 1,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.killer1", "survival": 100.0},
                        {"id": "p3", "account_id": "account.finisher1", "survival": 100.0},
                    ],
                },
                {
                    "id": "r2",
                    "team_id": 2,
                    "rank": 2,
                    "participants": [
                        {"id": "p2", "account_id": "account.victim1", "survival": 50.0},
                        {"id": "p4", "account_id": "account.reviver2", "survival": 60.0},
                    ],
                },
            ]
            m1 = _make_match_doc("ce-kill-bool", rosters=rosters)
            t1 = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                # Bool phase must NOT become "1"
                {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:01Z", "phase": True},
                # Knock at (1000, 2000) cm with known weapon code
                {
                    "_T": "LogPlayerMakeGroggy",
                    "_D": "2026-12-01T00:00:02Z",
                    "attacker": _actor(1, "account.killer1", (1000, 2000, 0)),
                    "victim": _actor(2, "account.victim1", (1100, 2100, 0)),
                    "damageCauserName": "WeapHK416_C",
                },
                {
                    "_T": "LogPlayerRevive",
                    "_D": "2026-12-01T00:00:03Z",
                    "reviver": _actor(2, "account.reviver2", (1100, 2100, 0)),
                    "victim": _actor(2, "account.victim1", (1100, 2100, 0)),
                },
                # Kill at (5000, 6000) and (7000, 8000) cm -> kill_events must use kill coords
                {
                    "_T": "LogPlayerKillV2",
                    "_D": "2026-12-01T00:00:04Z",
                    "killer": _actor(1, "account.killer1", (5000, 6000, 0)),
                    "victim": _actor(2, "account.victim1", (7000, 8000, 0)),
                    "finisher": _actor(1, "account.finisher1", (5500, 6500, 0)),
                    "killerDamageInfo": {"damageCauserName": "WeapKar98k_C"},
                },
                # Bool teamId, damage and x coordinate must NOT be treated as 1 / 1.0
                _damage_event(
                    "2026-12-01T00:00:05Z",
                    _actor(True, "account.killer1", (True, 3000, 0)),
                    _actor(2, "account.victim1", (3000, 0, 0)),
                    damage=True,
                ),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(data_root, "steam", "ce-kill-bool", m1, t1)

            # Counterexample 3: empty telemetry and all-unknown telemetry
            _write_bronze_pair(
                data_root,
                "steam",
                "ce-empty-tel",
                _make_match_doc("ce-empty-tel", rosters=rosters),
                [],
            )
            _write_bronze_pair(
                data_root,
                "steam",
                "ce-unknown-only",
                _make_match_doc("ce-unknown-only", rosters=rosters),
                [{"_T": "LogBrandNew", "_D": "2026-12-01T00:00:01Z"}],
            )

            # Counterexample 4 (CR-006-02): duplicate teamId invalidates roster -> event/index kept,
            # unresolvable team FKs nulled, excluded from combat
            dup_rosters = [
                {
                    "id": "r1",
                    "team_id": 7,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.d1", "survival": 10.0}
                    ],
                },
                {
                    "id": "r2",
                    "team_id": 7,
                    "rank": 2,
                    "participants": [
                        {"id": "p2", "account_id": "account.d2", "survival": 10.0}
                    ],
                },
            ]
            _write_bronze_pair(
                data_root,
                "steam",
                "ce-dup-team",
                _make_match_doc("ce-dup-team", rosters=dup_rosters),
                [
                    _damage_event(
                        "2026-12-01T00:00:05Z",
                        _actor(7, "account.d1", (0, 0, 0)),
                        _actor(8, "account.d2", (3000, 0, 0)),
                    )
                ],
            )

            result = normalize_snapshot(data_root, out_root)
            kills = list(read_table(result.path, "kill_events"))
            knocks = list(read_table(result.path, "knock_events"))
            revives = list(read_table(result.path, "revive_events"))
            events = list(read_table(result.path, "events"))
            damages = list(read_table(result.path, "damage_events"))
            rejects = list(read_table(result.path, "rejects"))
            matches = {r["match_id"]: r for r in read_table(result.path, "matches")}
            teams = list(read_table(result.path, "teams"))
            quality = list(read_table(result.path, "quality"))
            self._assert_quality_invariants(quality)
            self._assert_fk_invariants(result.path)

            # Kill coordinates come from kill event, not knock
            self.assertEqual(len(kills), 1)
            self.assertEqual(
                (
                    kills[0]["killer_x_m"],
                    kills[0]["killer_y_m"],
                    kills[0]["victim_x_m"],
                    kills[0]["victim_y_m"],
                ),
                (50.0, 60.0, 70.0, 80.0),
            )
            self.assertEqual(kills[0]["weapon_id"], "WeapKar98k_C")
            self.assertEqual(
                kills[0]["finisher_key"], player_key("steam", "account.finisher1")
            )
            self.assertEqual(len(knocks), 1)
            self.assertEqual(knocks[0]["weapon_id"], "WeapHK416_C")
            self.assertEqual(len(revives), 1)

            # Booleans rejected as phase, team, coordinate and damage
            bool_dmg = [
                r
                for r in events
                if r["match_id"] == "ce-kill-bool" and r["event_index"] == 5
            ][0]
            self.assertEqual(bool_dmg["phase"], "unknown")
            self.assertIsNone(bool_dmg["attacker_team"])
            self.assertIsNone(bool_dmg["attacker_x_m"])
            self.assertIsNone(bool_dmg["attacker_y_m"])
            self.assertIsNone(bool_dmg["damage"])
            self.assertFalse(bool_dmg["valid_for_combat"])

            # Empty and all-unknown telemetry emit match-level rejects
            rej_by_mid = {
                r["match_id"]: (r["event_index"], r["stage"], r["reason"])
                for r in rejects
            }
            self.assertEqual(
                rej_by_mid["ce-empty-tel"], (None, "telemetry", "telemetry_empty")
            )
            self.assertEqual(
                rej_by_mid["ce-unknown-only"],
                (None, "telemetry", "telemetry_no_known_event"),
            )

            # Duplicate team invalidates roster: teams empty, event/index kept, FKs nulled, not combat
            self.assertFalse(matches["ce-dup-team"]["roster_valid"])
            self.assertEqual(
                [r for r in teams if r["match_id"] == "ce-dup-team"], []
            )
            dup_q = {
                (r["feature"], r["event_type"]): r
                for r in quality
                if r["match_id"] == "ce-dup-team"
            }
            self.assertFalse(dup_q[("roster", "*")]["eligible"])
            self.assertIn("duplicate_team", dup_q[("roster", "*")]["reason"])
            self.assertFalse(dup_q[("combat", "LogPlayerTakeDamage")]["eligible"])
            self.assertEqual(
                dup_q[("combat", "LogPlayerTakeDamage")]["reason"], "roster_invalid=1"
            )
            self.assertEqual(
                dup_q[("attacker_team", "LogPlayerTakeDamage")]["reason"],
                "roster_invalid=1",
            )
            self.assertEqual(
                dup_q[("victim_team", "LogPlayerTakeDamage")]["reason"],
                "roster_invalid=1",
            )

            dup_dmg_ev = [r for r in events if r["match_id"] == "ce-dup-team"][0]
            self.assertEqual(dup_dmg_ev["event_index"], 0)
            self.assertIsNone(dup_dmg_ev["attacker_team"])
            self.assertIsNone(dup_dmg_ev["victim_team"])
            self.assertFalse(dup_dmg_ev["valid_for_combat"])

            dup_dmg_fact = [r for r in damages if r["match_id"] == "ce-dup-team"][0]
            self.assertEqual(dup_dmg_fact["event_index"], 0)
            self.assertIsNone(dup_dmg_fact["attacker_team"])
            self.assertIsNone(dup_dmg_fact["victim_team"])

            # Redaction check on reports, manifest, rejects and quality
            for rel in (
                "quality_report.json",
                "manifest.json",
                "silver/rejects.jsonl",
                "silver/quality.jsonl",
            ):
                body = (result.path / rel).read_text(encoding="utf-8")
                self.assertNotIn("account.", body)
                self.assertNotIn("ai.", body)

    def test_weapon_mapping_known_alias_unknown_and_null(self):
        # CR-006-04: versioned weapon mapping shared across damage, knock and kill
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            out_root = Path(tmp) / "out"

            rosters = [
                {
                    "id": "r1",
                    "team_id": 1,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.w1", "survival": 90.0}
                    ],
                },
                {
                    "id": "r2",
                    "team_id": 2,
                    "rank": 2,
                    "participants": [
                        {"id": "p2", "account_id": "account.w2", "survival": 60.0}
                    ],
                },
            ]
            m_doc = _make_match_doc("m-weapons", rosters=rosters)
            a1 = _actor(1, "account.w1", (1000, 1000, 0))
            a2 = _actor(2, "account.w2", (3000, 1000, 0))
            t_doc = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                # Damage: known, skin alias, arbitrary unknown, null, blank
                _damage_event("2026-12-01T00:00:01Z", a1, a2, weapon="WeapHK416_C"),
                _damage_event("2026-12-01T00:00:02Z", a1, a2, weapon="WeapDuncansHK416_C"),
                _damage_event("2026-12-01T00:00:03Z", a1, a2, weapon="WeapFakeCustom999_C"),
                _damage_event("2026-12-01T00:00:04Z", a1, a2, weapon=None),
                _damage_event("2026-12-01T00:00:05Z", a1, a2, weapon="   "),
                # Knock: known, skin alias, arbitrary unknown, missing
                {
                    "_T": "LogPlayerMakeGroggy",
                    "_D": "2026-12-01T00:00:06Z",
                    "attacker": a1,
                    "victim": a2,
                    "damageCauserName": "WeapAK47_C",
                },
                {
                    "_T": "LogPlayerMakeGroggy",
                    "_D": "2026-12-01T00:00:07Z",
                    "attacker": a1,
                    "victim": a2,
                    "damageCauserName": "WeapLunchmeatsAK47_C",
                },
                {
                    "_T": "LogPlayerMakeGroggy",
                    "_D": "2026-12-01T00:00:08Z",
                    "attacker": a1,
                    "victim": a2,
                    "damageCauserName": "NotARealWeapon_C",
                },
                {
                    "_T": "LogPlayerMakeGroggy",
                    "_D": "2026-12-01T00:00:09Z",
                    "attacker": a1,
                    "victim": a2,
                },
                # Kill: known, skin alias, unlisted code, null damageInfo
                {
                    "_T": "LogPlayerKillV2",
                    "_D": "2026-12-01T00:00:10Z",
                    "killer": a1,
                    "victim": a2,
                    "finisher": a1,
                    "killerDamageInfo": {"damageCauserName": "WeapKar98k_C"},
                },
                {
                    "_T": "LogPlayerKillV2",
                    "_D": "2026-12-01T00:00:11Z",
                    "killer": a1,
                    "victim": a2,
                    "finisher": a1,
                    "killerDamageInfo": {"damageCauserName": "WeapJuliesKar98k_C"},
                },
                {
                    "_T": "LogPlayerKillV2",
                    "_D": "2026-12-01T00:00:12Z",
                    "killer": a1,
                    "victim": a2,
                    "finisher": a1,
                    "killerDamageInfo": {"damageCauserName": "WeapUnlistedRaw_C"},
                },
                {
                    "_T": "LogPlayerKillV2",
                    "_D": "2026-12-01T00:00:13Z",
                    "killer": a1,
                    "victim": a2,
                    "finisher": a1,
                    "killerDamageInfo": None,
                },
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(data_root, "steam", "m-weapons", m_doc, t_doc)

            result = normalize_snapshot(data_root, out_root)
            quality = list(read_table(result.path, "quality"))
            self._assert_quality_invariants(quality)
            self._assert_fk_invariants(result.path)
            self.assertEqual(result.manifest["config"]["weapon_id"], "weapon_codes_v1")
            self.assertIn("WeapHK416_C", WEAPON_CODES)
            self.assertNotIn("WeapFakeCustom999_C", WEAPON_CODES)

            dmg_w = {
                r["event_index"]: r["weapon_id"]
                for r in read_table(result.path, "damage_events")
            }
            ev_w = {
                r["event_index"]: r["weapon_id"]
                for r in read_table(result.path, "events")
                if r["event_type"] == "LogPlayerTakeDamage"
            }
            knock_w = {
                r["event_index"]: r["weapon_id"]
                for r in read_table(result.path, "knock_events")
            }
            kill_w = {
                r["event_index"]: r["weapon_id"]
                for r in read_table(result.path, "kill_events")
            }

            expected_dmg = {
                1: "WeapHK416_C",
                2: "WeapHK416_C",
                3: "unknown",
                4: None,
                5: None,
            }
            self.assertEqual(dmg_w, expected_dmg)
            self.assertEqual(ev_w, expected_dmg)
            self.assertEqual(
                knock_w,
                {6: "WeapAK47_C", 7: "WeapAK47_C", 8: "unknown", 9: None},
            )
            self.assertEqual(
                kill_w,
                {10: "WeapKar98k_C", 11: "WeapKar98k_C", 12: "unknown", 13: None},
            )

            wq = {
                r["event_type"]: r
                for r in quality
                if r["feature"] == "weapon"
            }
            self.assertEqual(
                (
                    wq["LogPlayerTakeDamage"]["input_count"],
                    wq["LogPlayerTakeDamage"]["accepted_count"],
                    wq["LogPlayerTakeDamage"]["rejected_count"],
                    wq["LogPlayerTakeDamage"]["reason"],
                ),
                (5, 2, 3, "missing_weapon=2;unknown_weapon=1"),
            )
            self.assertEqual(
                (
                    wq["LogPlayerMakeGroggy"]["input_count"],
                    wq["LogPlayerMakeGroggy"]["accepted_count"],
                    wq["LogPlayerMakeGroggy"]["rejected_count"],
                    wq["LogPlayerMakeGroggy"]["reason"],
                ),
                (4, 2, 2, "missing_weapon=1;unknown_weapon=1"),
            )
            self.assertEqual(
                (
                    wq["LogPlayerKillV2"]["input_count"],
                    wq["LogPlayerKillV2"]["accepted_count"],
                    wq["LogPlayerKillV2"]["rejected_count"],
                    wq["LogPlayerKillV2"]["reason"],
                ),
                (4, 2, 2, "missing_weapon=1;unknown_weapon=1"),
            )

            # Arbitrary unmapped weapon strings must never pass through to Silver fact tables
            for table in ("events", "damage_events", "knock_events", "kill_events"):
                body = (result.path / "silver" / f"{table}.jsonl").read_text(
                    encoding="utf-8"
                )
                for raw_code in (
                    "WeapFakeCustom999_C",
                    "NotARealWeapon_C",
                    "WeapUnlistedRaw_C",
                ):
                    self.assertNotIn(raw_code, body)

    def test_unknown_map_bounds_and_zone_bounds(self):
        # CR-006-03 / F-02: finite vs map-verified coordinates, unknown-map negatives, zone bounds
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            out_root = Path(tmp) / "out"

            rosters = [
                {
                    "id": "r1",
                    "team_id": 1,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.m1", "survival": 90.0}
                    ],
                },
            ]
            # 1. Known map Erangel_Main (816000 cm)
            m_known = _make_match_doc(
                "m-known-map", map_name="Erangel_Main", rosters=rosters
            )
            t_known = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                {
                    "_T": "LogPlayerPosition",
                    "_D": "2026-12-01T00:00:01Z",
                    "character": _actor(1, "account.m1", (0, 816000, 500)),
                },
                {
                    "_T": "LogPlayerPosition",
                    "_D": "2026-12-01T00:00:02Z",
                    "character": _actor(1, "account.m1", (-1, 1000, 250)),
                },
                {
                    "_T": "LogPlayerPosition",
                    "_D": "2026-12-01T00:00:03Z",
                    "character": _actor(1, "account.m1", (816001, 1000, -100)),
                },
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01T00:00:04Z",
                    "gameState": {
                        "safetyZonePosition": {"x": 400000, "y": 400000, "z": 0},
                        "safetyZoneRadius": 150000,
                    },
                },
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01T00:00:05Z",
                    "gameState": {
                        "safetyZonePosition": {"x": 900000, "y": 400000, "z": 0},
                        "safetyZoneRadius": 150000,
                    },
                },
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01T00:00:06Z",
                    "gameState": {
                        "safetyZonePosition": {"x": -50, "y": 400000, "z": 0},
                        "safetyZoneRadius": 100000,
                    },
                },
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01T00:00:07Z",
                    "gameState": {
                        "safetyZonePosition": {"x": 400000, "y": 400000, "z": 0},
                        "safetyZoneRadius": -10,
                    },
                },
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(data_root, "steam", "m-known-map", m_known, t_known)

            # 2. Unknown map MysteryIsland_Main
            m_unknown = _make_match_doc(
                "m-unknown-map", map_name="MysteryIsland_Main", rosters=rosters
            )
            t_unknown = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                {
                    "_T": "LogPlayerPosition",
                    "_D": "2026-12-01T00:00:01Z",
                    "character": _actor(1, "account.m1", (3000, 4000, 200)),
                },
                {
                    "_T": "LogPlayerPosition",
                    "_D": "2026-12-01T00:00:02Z",
                    "character": _actor(1, "account.m1", (-100, 4000, 200)),
                },
                {
                    "_T": "LogPlayerPosition",
                    "_D": "2026-12-01T00:00:03Z",
                    "character": _actor(1, "account.m1", (3000, -1, 0)),
                },
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01T00:00:04Z",
                    "gameState": {
                        "safetyZonePosition": {"x": 30000, "y": 40000, "z": 0},
                        "safetyZoneRadius": 10000,
                    },
                },
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01T00:00:05Z",
                    "gameState": {
                        "safetyZonePosition": {"x": -500, "y": 40000, "z": 0},
                        "safetyZoneRadius": 10000,
                    },
                },
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(data_root, "steam", "m-unknown-map", m_unknown, t_unknown)

            result = normalize_snapshot(data_root, out_root)
            quality = list(read_table(result.path, "quality"))
            self._assert_quality_invariants(quality)
            self._assert_fk_invariants(result.path)

            pos = {
                (r["match_id"], r["event_index"]): (r["x_m"], r["y_m"], r["z_m"])
                for r in read_table(result.path, "positions")
            }
            zones = {
                (r["match_id"], r["event_index"]): (
                    r["center_x_m"],
                    r["center_y_m"],
                    r["radius_m"],
                )
                for r in read_table(result.path, "zones")
            }
            q_idx = {(r["match_id"], r["feature"], r["event_type"]): r for r in quality}

            # Known map positions and zones
            self.assertEqual(pos[("m-known-map", 1)], (0.0, 8160.0, 5.0))
            self.assertEqual(pos[("m-known-map", 2)], (None, None, 2.5))
            self.assertEqual(pos[("m-known-map", 3)], (None, None, -1.0))
            self.assertEqual(zones[("m-known-map", 4)], (4000.0, 4000.0, 1500.0))
            self.assertEqual(zones[("m-known-map", 5)], (None, None, 1500.0))
            self.assertEqual(zones[("m-known-map", 6)], (None, None, 1000.0))
            self.assertEqual(zones[("m-known-map", 7)], (4000.0, 4000.0, None))

            self.assertEqual(
                (
                    q_idx[("m-known-map", "zone", "LogGameStatePeriodic")]["accepted_count"],
                    q_idx[("m-known-map", "zone", "LogGameStatePeriodic")]["reason"],
                ),
                (1, "invalid_radius=1;outside_map=2"),
            )
            self.assertEqual(
                (
                    q_idx[("m-known-map", "zone_location_in_map", "LogGameStatePeriodic")]["accepted_count"],
                    q_idx[("m-known-map", "zone_location_in_map", "LogGameStatePeriodic")]["reason"],
                ),
                (2, "outside_map=2"),
            )

            # Unknown map: negative x/y rejected as outside_map; positive kept finite but not map-verified
            self.assertEqual(pos[("m-unknown-map", 1)], (30.0, 40.0, 2.0))
            self.assertEqual(pos[("m-unknown-map", 2)], (None, None, 2.0))
            self.assertEqual(pos[("m-unknown-map", 3)], (None, None, 0.0))
            self.assertEqual(zones[("m-unknown-map", 4)], (300.0, 400.0, 100.0))
            self.assertEqual(zones[("m-unknown-map", 5)], (None, None, 100.0))

            u_loc = q_idx[("m-unknown-map", "character_location", "LogPlayerPosition")]
            u_map = q_idx[
                ("m-unknown-map", "character_location_in_map", "LogPlayerPosition")
            ]
            self.assertTrue(u_loc["eligible"])
            self.assertEqual((u_loc["accepted_count"], u_loc["rejected_count"]), (1, 2))
            self.assertEqual(u_loc["reason"], "outside_map=2")
            self.assertFalse(u_map["eligible"])
            self.assertEqual((u_map["accepted_count"], u_map["rejected_count"]), (0, 3))
            self.assertEqual(u_map["reason"], "map_bounds_unknown=1;outside_map=2")

            u_zone = q_idx[("m-unknown-map", "zone", "LogGameStatePeriodic")]
            u_zmap = q_idx[
                ("m-unknown-map", "zone_location_in_map", "LogGameStatePeriodic")
            ]
            self.assertTrue(u_zone["eligible"])
            self.assertEqual(u_zone["reason"], "outside_map=1")
            self.assertFalse(u_zmap["eligible"])
            self.assertEqual(u_zmap["reason"], "map_bounds_unknown=1;outside_map=1")

    def test_symlink_traversal_blocked_outside_data_root(self):
        # CR-006-05: symlinks below data_root must never be traversed, listed or read
        with tempfile.TemporaryDirectory() as tmp:
            outside = Path(tmp) / "outside_secret"
            outside_shard_dir = outside / "secret_shard_dir"
            outside_shard_dir.mkdir(parents=True)
            (outside_shard_dir / "outside-secret-match.json").write_text(
                "OUTSIDE_SECRET_PAYLOAD", encoding="utf-8"
            )
            outside_file = outside / "secret_file.json"
            outside_file.write_text("OUTSIDE_FILE_SECRET", encoding="utf-8")

            outside_manifests = outside / "secret_manifests"
            (outside_manifests / "steam").mkdir(parents=True)
            (outside_manifests / "steam" / "outside-root-match.json").write_text(
                "OUTSIDE_ROOT_PAYLOAD", encoding="utf-8"
            )

            rosters = [
                {
                    "id": "r1",
                    "team_id": 1,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.ok1", "survival": 60.0}
                    ],
                },
            ]
            tel = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]

            # Case A: symlinked shard dir + symlinked manifest & telemetry files
            data_root_a = Path(tmp) / "data_a"
            out_a = Path(tmp) / "out_a"
            _write_bronze_pair(
                data_root_a, "steam", "valid-1", _make_match_doc("valid-1", rosters=rosters), tel
            )
            _write_bronze_pair(
                data_root_a, "steam", "sym-tel", _make_match_doc("sym-tel", rosters=rosters), tel
            )
            sym_tel_path = data_root_a / "bronze" / "telemetry" / "steam" / "sym-tel.json"
            sym_tel_path.unlink()
            os.symlink(outside_file, sym_tel_path)
            os.symlink(
                outside_file,
                data_root_a / "bronze" / "manifests" / "steam" / "sym-manifest.json",
            )
            os.symlink(
                outside_shard_dir,
                data_root_a / "bronze" / "manifests" / "sym_shard",
            )

            keys_a, unsafe_a = list_keys(data_root_a)
            self.assertEqual(unsafe_a, 1)
            self.assertEqual(
                keys_a,
                [("steam", "sym-manifest"), ("steam", "sym-tel"), ("steam", "valid-1")],
            )
            self.assertNotIn(("sym_shard", "outside-secret-match"), keys_a)

            for shard, mid, expected in (
                ("sym_shard", "outside-secret-match", ("manifest", "manifest_not_regular")),
                ("steam", "sym-manifest", ("manifest", "manifest_not_regular")),
                ("steam", "sym-tel", ("telemetry", "telemetry_not_regular")),
            ):
                with self.assertRaises(PairError) as cm:
                    load_pair(data_root_a, shard, mid)
                self.assertEqual((cm.exception.stage, cm.exception.reason), expected)

            result = normalize_snapshot(data_root_a, out_a)
            self.assertEqual(result.manifest["ignored_unsafe_names"], 1)
            self.assertEqual(result.report["input_matches"], 3)
            self.assertEqual(result.report["normalized_matches"], 1)
            self.assertEqual(result.report["failed_matches"], 2)

            rejects = {
                r["match_id"]: (r["stage"], r["reason"])
                for r in read_table(result.path, "rejects")
            }
            self.assertEqual(
                rejects,
                {
                    "sym-manifest": ("manifest", "manifest_not_regular"),
                    "sym-tel": ("telemetry", "telemetry_not_regular"),
                },
            )

            for path in result.path.rglob("*"):
                if path.is_file():
                    content = path.read_text(encoding="utf-8")
                    for forbidden in (
                        "outside-secret-match",
                        "sym_shard",
                        "OUTSIDE_SECRET_PAYLOAD",
                        "OUTSIDE_FILE_SECRET",
                    ):
                        self.assertNotIn(forbidden, content)

            # Case B: bronze/manifests itself is a symlink to outside directory
            data_root_b = Path(tmp) / "data_b"
            (data_root_b / "bronze").mkdir(parents=True)
            os.symlink(outside_manifests, data_root_b / "bronze" / "manifests")
            self.assertEqual(list_keys(data_root_b), ([], 1))
            with self.assertRaises(SnapshotError) as cm_b:
                normalize_snapshot(data_root_b, Path(tmp) / "out_b")
            self.assertIn("1 unsafe names ignored", str(cm_b.exception))
            self.assertNotIn("outside-root-match", str(cm_b.exception))

            # Case C: bronze itself is a symlink to outside directory
            data_root_c = Path(tmp) / "data_c"
            data_root_c.mkdir(parents=True)
            os.symlink(outside, data_root_c / "bronze")
            self.assertEqual(list_keys(data_root_c), ([], 1))
            with self.assertRaises(SnapshotError):
                normalize_snapshot(data_root_c, Path(tmp) / "out_c")

    def test_self_damage_and_participant_team_conflict(self):
        # CR-006-06: self-damage excluded even with conflicting teams; participant team conflict tracked
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            out_root = Path(tmp) / "out"

            rosters = [
                {
                    "id": "r1",
                    "team_id": 1,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.alpha1", "survival": 90.0},
                        {"id": "p1b", "account_id": "account.alpha2", "survival": 85.0},
                    ],
                },
                {
                    "id": "r2",
                    "team_id": 2,
                    "rank": 2,
                    "participants": [
                        {"id": "p2", "account_id": "account.beta1", "survival": 70.0}
                    ],
                },
                {
                    "id": "r3",
                    "team_id": 3,
                    "rank": 3,
                    "participants": [
                        {"id": "p3", "account_id": "account.gamma1", "survival": 60.0}
                    ],
                },
            ]
            m_conflict = _make_match_doc(
                "ce-self-conflict", mode="squad-fpp", rosters=rosters
            )
            t_conflict = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                # idx 1: valid opposing hit (p1 team 1 -> p2 team 2) -> ONLY valid combat hit
                _damage_event(
                    "2026-12-01T00:00:05Z",
                    _actor(1, "account.alpha1", (1000, 1000, 0)),
                    _actor(2, "account.beta1", (3000, 1000, 0)),
                    damage=20,
                ),
                # idx 2: self-damage with spoofed/conflicting victim teamId (1 vs 2)
                _damage_event(
                    "2026-12-01T00:00:06Z",
                    _actor(1, "account.alpha1", (1000, 1000, 0)),
                    _actor(2, "account.alpha1", (1000, 1000, 0)),
                    damage=15,
                ),
                # idx 3: self-damage with matching teamId (1 vs 1) -> self_damage, not same_team
                _damage_event(
                    "2026-12-01T00:00:07Z",
                    _actor(1, "account.alpha1", (1000, 1000, 0)),
                    _actor(1, "account.alpha1", (1000, 1000, 0)),
                    damage=10,
                ),
                # idx 4: friendly fire between distinct teammates -> same_team
                _damage_event(
                    "2026-12-01T00:00:08Z",
                    _actor(1, "account.alpha1", (1000, 1000, 0)),
                    _actor(1, "account.alpha2", (1500, 1000, 0)),
                    damage=10,
                ),
                # idx 5: attacker team conflicts with p1 roster team 1 (claims team 3)
                _damage_event(
                    "2026-12-01T00:00:09Z",
                    _actor(3, "account.alpha1", (1000, 1000, 0)),
                    _actor(2, "account.beta1", (3000, 1000, 0)),
                    damage=25,
                ),
                # idx 6: victim team conflicts with p2 roster team 2 (claims team 3)
                _damage_event(
                    "2026-12-01T00:00:10Z",
                    _actor(1, "account.alpha1", (1000, 1000, 0)),
                    _actor(3, "account.beta1", (3000, 1000, 0)),
                    damage=25,
                ),
                # idx 7: unlinked account self-damage claiming opposing roster teams (1 vs 2)
                _damage_event(
                    "2026-12-01T00:00:11Z",
                    _actor(1, "account.ghost", (1000, 1000, 0)),
                    _actor(2, "account.ghost", (1000, 1000, 0)),
                    damage=12,
                ),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(
                data_root, "steam", "ce-self-conflict", m_conflict, t_conflict
            )

            # Second match: invalid roster (empty) + self-damage -> still tagged self_damage
            m_no_roster = _make_match_doc(
                "ce-self-no-roster",
                mode="training",
                match_type="training",
                rosters=[],
            )
            t_no_roster = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                _damage_event(
                    "2026-12-01T00:00:05Z",
                    _actor(1, "account.solo1", (1000, 1000, 0)),
                    _actor(2, "account.solo1", (1000, 1000, 0)),
                    damage=15,
                ),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(
                data_root, "steam", "ce-self-no-roster", m_no_roster, t_no_roster
            )

            result = normalize_snapshot(data_root, out_root)
            events = list(read_table(result.path, "events"))
            damages = list(read_table(result.path, "damage_events"))
            quality = list(read_table(result.path, "quality"))
            self._assert_quality_invariants(quality)
            self._assert_fk_invariants(result.path)

            ev_by_idx = {
                r["event_index"]: r
                for r in events
                if r["match_id"] == "ce-self-conflict"
            }
            dmg_by_idx = {
                r["event_index"]: r
                for r in damages
                if r["match_id"] == "ce-self-conflict"
            }
            # All 7 damage rows and raw indices preserved
            self.assertEqual(sorted(dmg_by_idx.keys()), [1, 2, 3, 4, 5, 6, 7])

            pk_alpha1 = player_key("steam", "account.alpha1")
            pk_beta1 = player_key("steam", "account.beta1")

            # idx 1: sole valid hostile hit
            self.assertTrue(ev_by_idx[1]["valid_for_combat"])
            self.assertEqual(
                (ev_by_idx[1]["attacker_team"], ev_by_idx[1]["victim_team"]),
                ("1", "2"),
            )

            # idx 2: self-damage with conflicting victim team -> excluded, victim_team nulled
            self.assertFalse(ev_by_idx[2]["valid_for_combat"])
            self.assertEqual(ev_by_idx[2]["attacker_team"], "1")
            self.assertIsNone(ev_by_idx[2]["victim_team"])
            self.assertEqual(ev_by_idx[2]["attacker_key"], pk_alpha1)
            self.assertEqual(ev_by_idx[2]["victim_key"], pk_alpha1)
            self.assertEqual(dmg_by_idx[2]["attacker_team"], "1")
            self.assertIsNone(dmg_by_idx[2]["victim_team"])

            # idx 3 & 4: self-damage and friendly fire both non-combat
            self.assertFalse(ev_by_idx[3]["valid_for_combat"])
            self.assertFalse(ev_by_idx[4]["valid_for_combat"])

            # idx 5: attacker team conflict -> attacker_team nulled, non-combat
            self.assertFalse(ev_by_idx[5]["valid_for_combat"])
            self.assertIsNone(ev_by_idx[5]["attacker_team"])
            self.assertEqual(ev_by_idx[5]["victim_team"], "2")
            self.assertEqual(ev_by_idx[5]["attacker_key"], pk_alpha1)
            self.assertEqual(ev_by_idx[5]["victim_key"], pk_beta1)

            # idx 6: victim team conflict -> victim_team nulled, non-combat
            self.assertFalse(ev_by_idx[6]["valid_for_combat"])
            self.assertEqual(ev_by_idx[6]["attacker_team"], "1")
            self.assertIsNone(ev_by_idx[6]["victim_team"])

            # idx 7: unlinked self-damage -> non-combat even with valid distinct team IDs
            self.assertFalse(ev_by_idx[7]["valid_for_combat"])
            self.assertIsNone(ev_by_idx[7]["attacker_key"])
            self.assertIsNone(ev_by_idx[7]["victim_key"])
            self.assertEqual(
                (ev_by_idx[7]["attacker_team"], ev_by_idx[7]["victim_team"]),
                ("1", "2"),
            )

            q_idx = {(r["match_id"], r["feature"], r["event_type"]): r for r in quality}
            combat_q = q_idx[("ce-self-conflict", "combat", "LogPlayerTakeDamage")]
            self.assertTrue(combat_q["eligible"])
            self.assertEqual(
                (combat_q["input_count"], combat_q["accepted_count"], combat_q["rejected_count"]),
                (7, 1, 6),
            )
            self.assertEqual(
                combat_q["reason"],
                "attacker_team_conflict=1;same_team=1;self_damage=3;victim_team_conflict=1",
            )

            att_q = q_idx[("ce-self-conflict", "attacker_team", "LogPlayerTakeDamage")]
            self.assertEqual(
                (att_q["input_count"], att_q["accepted_count"], att_q["rejected_count"], att_q["reason"]),
                (7, 6, 1, "team_conflict=1"),
            )
            vic_q = q_idx[("ce-self-conflict", "victim_team", "LogPlayerTakeDamage")]
            self.assertEqual(
                (vic_q["input_count"], vic_q["accepted_count"], vic_q["rejected_count"], vic_q["reason"]),
                (7, 5, 2, "team_conflict=2"),
            )

            # Empty-roster match still classifies self-damage distinctly before roster_invalid
            nr_combat = q_idx[("ce-self-no-roster", "combat", "LogPlayerTakeDamage")]
            self.assertFalse(nr_combat["eligible"])
            self.assertEqual(nr_combat["reason"], "self_damage=1")
            self.assertEqual(
                q_idx[("ce-self-no-roster", "attacker_team", "LogPlayerTakeDamage")]["reason"],
                "roster_invalid=1",
            )
            self.assertEqual(
                q_idx[("ce-self-no-roster", "victim_team", "LogPlayerTakeDamage")]["reason"],
                "roster_invalid=1",
            )

            # Aggregated hit counts exclude all self-damage and team-conflict events
            groups = {g["mode"]: g for g in result.report["groups"]}
            self.assertEqual(
                groups["squad-fpp"]["hits"],
                {
                    "total": 1,
                    "with_known_bot": 0,
                    "with_unknown_kind": 1,
                    "without_known_bot": None,
                    "without_known_bot_rate": None,
                },
            )
            self.assertEqual(groups["training"]["hits"]["total"], 0)

    def test_rerun_rejects_symlink_and_non_regular_snapshot_target(self):
        # CR-006-07: rerun verifies snapshot target and tree with lstat before opening any file
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            ref_out = Path(tmp) / "ref_out"

            rosters = [
                {
                    "id": "r1",
                    "team_id": 1,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.rr1", "survival": 60.0}
                    ],
                },
            ]
            _write_bronze_pair(
                data_root,
                "steam",
                "m-rerun-safe",
                _make_match_doc("m-rerun-safe", rosters=rosters),
                [
                    {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                    {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
                ],
            )
            ref = normalize_snapshot(data_root, ref_out)
            snap_id = ref.snapshot_id

            # Case 1: output_root/{snapshot_id} is a symlink to an outside identical snapshot copy
            outside_copy = Path(tmp) / "outside_copy"
            shutil.copytree(ref.path, outside_copy)
            outside_before = _tree_digests(outside_copy)
            out_sym_copy = Path(tmp) / "out_sym_copy"
            out_sym_copy.mkdir()
            os.symlink(outside_copy, out_sym_copy / snap_id)

            with self.assertRaises(SnapshotError):
                normalize_snapshot(data_root, out_sym_copy)
            self.assertEqual(outside_before, _tree_digests(outside_copy))
            self._assert_no_staging_dirs(out_sym_copy)

            # CLI must exit 2 and must not succeed or leak outside target
            env = {
                **os.environ,
                "PYTHONPATH": str(REPO_ROOT),
                "PYTHONDONTWRITEBYTECODE": "1",
            }
            proc = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "pipelines.normalize",
                    "--data-root",
                    str(data_root),
                    "--output",
                    str(out_sym_copy),
                ],
                cwd=str(REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 2)
            self.assertIn("not a regular directory", proc.stderr)
            self.assertNotIn("outside_copy", proc.stderr)
            self._assert_no_staging_dirs(out_sym_copy)

            # Case 2: output_root/{snapshot_id} is a symlink to an outside dir containing a FIFO
            outside_fifo_dir = Path(tmp) / "outside_fifo_dir"
            outside_fifo_dir.mkdir()
            if hasattr(os, "mkfifo"):
                os.mkfifo(outside_fifo_dir / "trap.fifo")
            out_sym_fifo = Path(tmp) / "out_sym_fifo"
            out_sym_fifo.mkdir()
            os.symlink(outside_fifo_dir, out_sym_fifo / snap_id)

            with self.assertRaises(SnapshotError):
                normalize_snapshot(data_root, out_sym_fifo)
            self._assert_no_staging_dirs(out_sym_fifo)

            # Case 3: output_root/{snapshot_id} is a dangling symlink -> must fail safely without creating target
            missing_target = Path(tmp) / "missing_outside_target"
            out_dangling = Path(tmp) / "out_dangling"
            out_dangling.mkdir()
            os.symlink(missing_target, out_dangling / snap_id)

            with self.assertRaises(SnapshotError):
                normalize_snapshot(data_root, out_dangling)
            self.assertFalse(missing_target.exists())
            self.assertTrue((out_dangling / snap_id).is_symlink())
            self._assert_no_staging_dirs(out_dangling)

            # Case 4: output_root/{snapshot_id} is a regular file -> must fail and leave file untouched
            out_file = Path(tmp) / "out_file"
            out_file.mkdir()
            (out_file / snap_id).write_text("KEEP_ORIGINAL_FILE", encoding="utf-8")

            with self.assertRaises(SnapshotError):
                normalize_snapshot(data_root, out_file)
            self.assertEqual(
                (out_file / snap_id).read_text(encoding="utf-8"),
                "KEEP_ORIGINAL_FILE",
            )
            self._assert_no_staging_dirs(out_file)

            # Case 5: plain snapshot dir containing a symlinked file -> rejected before reading
            out_inner_file = Path(tmp) / "out_inner_file"
            r_inner_file = normalize_snapshot(data_root, out_inner_file)
            outside_secret = Path(tmp) / "outside_secret.txt"
            outside_secret.write_text("OUTSIDE_SNAPSHOT_SECRET", encoding="utf-8")
            (r_inner_file.path / "manifest.json").unlink()
            os.symlink(outside_secret, r_inner_file.path / "manifest.json")

            with self.assertRaises(SnapshotError) as cm_inner_file:
                normalize_snapshot(data_root, out_inner_file)
            self.assertNotIn("OUTSIDE_SNAPSHOT_SECRET", str(cm_inner_file.exception))
            self._assert_no_staging_dirs(out_inner_file)

            # Case 6: plain snapshot dir containing a symlinked subdirectory -> rejected
            out_inner_dir = Path(tmp) / "out_inner_dir"
            r_inner_dir = normalize_snapshot(data_root, out_inner_dir)
            outside_silver = Path(tmp) / "outside_silver"
            shutil.move(str(r_inner_dir.path / "silver"), str(outside_silver))
            os.symlink(outside_silver, r_inner_dir.path / "silver")

            with self.assertRaises(SnapshotError):
                normalize_snapshot(data_root, out_inner_dir)
            self._assert_no_staging_dirs(out_inner_dir)

            # Case 7: plain snapshot dir containing a FIFO special file -> rejected without opening
            if hasattr(os, "mkfifo"):
                out_inner_fifo = Path(tmp) / "out_inner_fifo"
                r_inner_fifo = normalize_snapshot(data_root, out_inner_fifo)
                os.mkfifo(r_inner_fifo.path / "zz_trap.fifo")

                with self.assertRaises(SnapshotError):
                    normalize_snapshot(data_root, out_inner_fifo)
                self._assert_no_staging_dirs(out_inner_fifo)

            # Case 8: tampered regular file inside existing snapshot -> rejected, never overwritten
            out_tampered = Path(tmp) / "out_tampered"
            r_tampered = normalize_snapshot(data_root, out_tampered)
            (r_tampered.path / "quality_report.json").write_text("{}\n", encoding="utf-8")

            with self.assertRaises(SnapshotError):
                normalize_snapshot(data_root, out_tampered)
            self.assertEqual(
                (r_tampered.path / "quality_report.json").read_text(encoding="utf-8"),
                "{}\n",
            )
            self._assert_no_staging_dirs(out_tampered)

    def test_zone_coverage_includes_rejected_periodic_events(self):
        # CR-006-08: rejected LogGameStatePeriodic events count in zone and zone_location_in_map
        with tempfile.TemporaryDirectory() as tmp:
            data_root = Path(tmp) / "data"
            out_root = Path(tmp) / "out"

            rosters = [
                {
                    "id": "r1",
                    "team_id": 1,
                    "rank": 1,
                    "participants": [
                        {"id": "p1", "account_id": "account.z1", "survival": 60.0}
                    ],
                },
            ]

            # 1. Known map: mix of valid, missing _D, invalid _D, outside_map, invalid_radius
            m_mixed = _make_match_doc(
                "m-zone-mixed-known",
                map_name="Erangel_Main",
                mode="squad-fpp",
                rosters=rosters,
            )
            t_mixed = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                # idx 1: valid zone & in-map
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01T00:00:01Z",
                    "gameState": {
                        "safetyZonePosition": {"x": 400000, "y": 400000, "z": 0},
                        "safetyZoneRadius": 150000,
                    },
                },
                # idx 2: missing _D -> event_rejected in both zone features
                {
                    "_T": "LogGameStatePeriodic",
                    "gameState": {
                        "safetyZonePosition": {"x": 400000, "y": 400000, "z": 0},
                        "safetyZoneRadius": 120000,
                    },
                },
                # idx 3: invalid _D (no timezone) -> event_rejected in both zone features
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01 00:00:03",
                    "gameState": {
                        "safetyZonePosition": {"x": 400000, "y": 400000, "z": 0},
                        "safetyZoneRadius": 110000,
                    },
                },
                # idx 4: valid _D, outside Erangel_Main
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01T00:00:04Z",
                    "gameState": {
                        "safetyZonePosition": {"x": 900000, "y": 400000, "z": 0},
                        "safetyZoneRadius": 100000,
                    },
                },
                # idx 5: valid _D, valid in-map center, negative radius
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01T00:00:05Z",
                    "gameState": {
                        "safetyZonePosition": {"x": 400000, "y": 400000, "z": 0},
                        "safetyZoneRadius": -5,
                    },
                },
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(
                data_root, "steam", "m-zone-mixed-known", m_mixed, t_mixed
            )

            # 2. All LogGameStatePeriodic rejected -> both zone features present with 0/2
            m_all_rej = _make_match_doc(
                "m-zone-all-rejected",
                map_name="Erangel_Main",
                mode="squad",
                rosters=rosters,
            )
            t_all_rej = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                {
                    "_T": "LogGameStatePeriodic",
                    "gameState": {
                        "safetyZonePosition": {"x": 400000, "y": 400000, "z": 0},
                        "safetyZoneRadius": 100000,
                    },
                },
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "not-a-timestamp",
                    "gameState": {
                        "safetyZonePosition": {"x": 400000, "y": 400000, "z": 0},
                        "safetyZoneRadius": 100000,
                    },
                },
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(
                data_root, "steam", "m-zone-all-rejected", m_all_rej, t_all_rej
            )

            # 3. Unknown map: 1 valid + 1 missing _D
            m_unk_map = _make_match_doc(
                "m-zone-mixed-unknown-map",
                map_name="MysteryIsland_Main",
                mode="solo-fpp",
                rosters=rosters,
            )
            t_unk_map = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                {
                    "_T": "LogGameStatePeriodic",
                    "_D": "2026-12-01T00:00:01Z",
                    "gameState": {
                        "safetyZonePosition": {"x": 30000, "y": 40000, "z": 0},
                        "safetyZoneRadius": 10000,
                    },
                },
                {
                    "_T": "LogGameStatePeriodic",
                    "gameState": {
                        "safetyZonePosition": {"x": 30000, "y": 40000, "z": 0},
                        "safetyZoneRadius": 10000,
                    },
                },
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(
                data_root, "steam", "m-zone-mixed-unknown-map", m_unk_map, t_unk_map
            )

            result = normalize_snapshot(data_root, out_root)
            quality = list(read_table(result.path, "quality"))
            zones = list(read_table(result.path, "zones"))
            rejects = list(read_table(result.path, "rejects"))
            self._assert_quality_invariants(quality)
            self._assert_fk_invariants(result.path)

            q_idx = {(r["match_id"], r["feature"], r["event_type"]): r for r in quality}

            # Known map mixed: denominator MUST be 5, never 3
            self.assertEqual(
                [r["event_index"] for r in zones if r["match_id"] == "m-zone-mixed-known"],
                [1, 4, 5],
            )
            self.assertEqual(
                {
                    r["event_index"]: r["reason"]
                    for r in rejects
                    if r["match_id"] == "m-zone-mixed-known"
                },
                {2: "missing_timestamp", 3: "invalid_timestamp"},
            )
            z_mixed = q_idx[("m-zone-mixed-known", "zone", "LogGameStatePeriodic")]
            self.assertTrue(z_mixed["eligible"])
            self.assertEqual(
                (z_mixed["input_count"], z_mixed["accepted_count"], z_mixed["rejected_count"]),
                (5, 1, 4),
            )
            self.assertEqual(
                z_mixed["reason"], "event_rejected=2;invalid_radius=1;outside_map=1"
            )

            zm_mixed = q_idx[
                ("m-zone-mixed-known", "zone_location_in_map", "LogGameStatePeriodic")
            ]
            self.assertTrue(zm_mixed["eligible"])
            self.assertEqual(
                (zm_mixed["input_count"], zm_mixed["accepted_count"], zm_mixed["rejected_count"]),
                (5, 2, 3),
            )
            self.assertEqual(zm_mixed["reason"], "event_rejected=2;outside_map=1")

            # All rejected match: 0 accepted, 2 rejected, eligible=False
            self.assertEqual(
                [r for r in zones if r["match_id"] == "m-zone-all-rejected"], []
            )
            for feature in ("zone", "zone_location_in_map"):
                row = q_idx[("m-zone-all-rejected", feature, "LogGameStatePeriodic")]
                self.assertFalse(row["eligible"])
                self.assertEqual(
                    (row["input_count"], row["accepted_count"], row["rejected_count"]),
                    (2, 0, 2),
                )
                self.assertEqual(row["reason"], "event_rejected=2")

            # Unknown map mixed: zone 1/2, zone_location_in_map 0/2
            z_unk = q_idx[("m-zone-mixed-unknown-map", "zone", "LogGameStatePeriodic")]
            self.assertTrue(z_unk["eligible"])
            self.assertEqual(
                (z_unk["input_count"], z_unk["accepted_count"], z_unk["rejected_count"]),
                (2, 1, 1),
            )
            self.assertEqual(z_unk["reason"], "event_rejected=1")

            zm_unk = q_idx[
                ("m-zone-mixed-unknown-map", "zone_location_in_map", "LogGameStatePeriodic")
            ]
            self.assertFalse(zm_unk["eligible"])
            self.assertEqual(
                (zm_unk["input_count"], zm_unk["accepted_count"], zm_unk["rejected_count"]),
                (2, 0, 2),
            )
            self.assertEqual(zm_unk["reason"], "event_rejected=1;map_bounds_unknown=1")

            # Verify aggregated quality_report coverage rates reflect rejected denominator
            groups = {g["mode"]: g for g in result.report["groups"]}
            sf_cov = {
                (c["feature"], c["event_type"]): c
                for c in groups["squad-fpp"]["coverage"]
            }
            self.assertAlmostEqual(
                sf_cov[("zone", "LogGameStatePeriodic")]["rate"], 0.2
            )
            self.assertEqual(
                sf_cov[("zone", "LogGameStatePeriodic")]["reasons"],
                {"event_rejected": 2, "invalid_radius": 1, "outside_map": 1},
            )
            self.assertAlmostEqual(
                sf_cov[("zone_location_in_map", "LogGameStatePeriodic")]["rate"], 0.4
            )
            self.assertEqual(
                sf_cov[("zone_location_in_map", "LogGameStatePeriodic")]["reasons"],
                {"event_rejected": 2, "outside_map": 1},
            )

            sq_cov = {
                (c["feature"], c["event_type"]): c for c in groups["squad"]["coverage"]
            }
            self.assertEqual(
                sq_cov[("zone", "LogGameStatePeriodic")]["rate"], 0.0
            )
            self.assertEqual(
                sq_cov[("zone_location_in_map", "LogGameStatePeriodic")]["rate"], 0.0
            )

            solo_cov = {
                (c["feature"], c["event_type"]): c
                for c in groups["solo-fpp"]["coverage"]
            }
            self.assertAlmostEqual(
                solo_cov[("zone", "LogGameStatePeriodic")]["rate"], 0.5
            )
            self.assertEqual(
                solo_cov[("zone_location_in_map", "LogGameStatePeriodic")]["rate"], 0.0
            )

    def test_cross_match_role_coverage_both_orders_and_all_roles(self):
        # CR-006-09: cross-match role coverage uses total group events as denominator in both orders
        roles = ("character", "attacker", "victim", "killer", "finisher", "reviver")
        role_features = ("team", "location", "location_in_map", "player")
        rosters = [
            {
                "id": "r1",
                "team_id": 1,
                "rank": 1,
                "participants": [
                    {"id": "p1", "account_id": "account.r1", "survival": 60.0}
                ],
            },
        ]

        with tempfile.TemporaryDirectory() as tmp:
            for role in roles:
                for has_first in (True, False):
                    with self.subTest(role=role, has_first=has_first):
                        case_dir = Path(tmp) / f"{role}_{'has' if has_first else 'lacks'}"
                        data_root = case_dir / "data"
                        out_root = case_dir / "out"

                        id_has = "m-1-has" if has_first else "m-2-has"
                        id_lacks = "m-2-lacks" if has_first else "m-1-lacks"

                        _write_bronze_pair(
                            data_root,
                            "steam",
                            id_has,
                            _make_match_doc(
                                id_has,
                                map_name="Erangel_Main",
                                mode="squad-fpp",
                                match_type="official",
                                rosters=rosters,
                            ),
                            [
                                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                                {
                                    "_T": "LogNew",
                                    "_D": "2026-12-01T00:00:05Z",
                                    role: _actor(1, "account.r1", (3000, 4000, 0)),
                                },
                                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
                            ],
                        )
                        _write_bronze_pair(
                            data_root,
                            "steam",
                            id_lacks,
                            _make_match_doc(
                                id_lacks,
                                map_name="Erangel_Main",
                                mode="squad-fpp",
                                match_type="official",
                                rosters=rosters,
                            ),
                            [
                                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                                {"_T": "LogNew", "_D": "2026-12-01T00:00:05Z"},
                                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
                            ],
                        )

                        result = normalize_snapshot(data_root, out_root)
                        self.assertEqual(
                            result.manifest["config"]["report_role_denominator"],
                            "all_events_in_group_v2",
                        )
                        quality = list(read_table(result.path, "quality"))
                        self._assert_quality_invariants(quality)
                        self._assert_fk_invariants(result.path)

                        disk_report = json.loads(
                            (result.path / "quality_report.json").read_text(
                                encoding="utf-8"
                            )
                        )
                        self.assertEqual(disk_report, result.report)
                        self.assertEqual(len(disk_report["groups"]), 1)
                        group = disk_report["groups"][0]
                        self.assertEqual(group["match_count"], 2)

                        cov = {
                            (c["feature"], c["event_type"]): c
                            for c in group["coverage"]
                        }
                        self._assert_coverage_entry(
                            cov[("event", "LogNew")],
                            input_count=2,
                            accepted_count=2,
                            rejected_count=0,
                            reasons={},
                            eligible_matches=2,
                        )
                        for suffix in role_features:
                            self._assert_coverage_entry(
                                cov[(f"{role}_{suffix}", "LogNew")],
                                input_count=2,
                                accepted_count=1,
                                rejected_count=1,
                                reasons={f"no_{role}": 1},
                                eligible_matches=1,
                            )

                        q_idx = {
                            (r["match_id"], r["feature"], r["event_type"]): r
                            for r in quality
                        }
                        self.assertEqual(
                            q_idx[(id_lacks, "event", "LogNew")]["input_count"], 1
                        )
                        for suffix in role_features:
                            row_has = q_idx[(id_has, f"{role}_{suffix}", "LogNew")]
                            self.assertTrue(row_has["eligible"])
                            self.assertEqual(
                                (
                                    row_has["input_count"],
                                    row_has["accepted_count"],
                                    row_has["rejected_count"],
                                    row_has["reason"],
                                ),
                                (1, 1, 0, None),
                            )
                            self.assertNotIn(
                                (id_lacks, f"{role}_{suffix}", "LogNew"), q_idx
                            )

                        # End-to-end CLI check on the exact CR-006-09 character counterexample
                        if role == "character" and has_first:
                            out_cli = case_dir / "out_cli"
                            env = {
                                **os.environ,
                                "PYTHONPATH": str(REPO_ROOT),
                                "PYTHONDONTWRITEBYTECODE": "1",
                            }
                            proc = subprocess.run(
                                [
                                    sys.executable,
                                    "-B",
                                    "-m",
                                    "pipelines.normalize",
                                    "--data-root",
                                    str(data_root),
                                    "--output",
                                    str(out_cli),
                                ],
                                cwd=str(REPO_ROOT),
                                env=env,
                                capture_output=True,
                                text=True,
                            )
                            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
                            cli_path = Path(json.loads(proc.stdout)["path"])
                            cli_report = json.loads(
                                (cli_path / "quality_report.json").read_text(
                                    encoding="utf-8"
                                )
                            )
                            cli_cov = {
                                (c["feature"], c["event_type"]): c
                                for c in cli_report["groups"][0]["coverage"]
                            }
                            self._assert_coverage_entry(
                                cli_cov[("character_team", "LogNew")],
                                input_count=2,
                                accepted_count=1,
                                rejected_count=1,
                                reasons={"no_character": 1},
                                eligible_matches=1,
                            )

            # Zero-eligible cross-match case: explicit null role in Match A + absent role in Match B
            for null_first in (True, False):
                with self.subTest(zero_eligible_null_first=null_first):
                    zdir = Path(tmp) / f"zero_{'null' if null_first else 'absent'}"
                    data_root = zdir / "data"
                    out_root = zdir / "out"
                    id_null = "m-1-null" if null_first else "m-2-null"
                    id_absent = "m-2-absent" if null_first else "m-1-absent"

                    _write_bronze_pair(
                        data_root,
                        "steam",
                        id_null,
                        _make_match_doc(
                            id_null,
                            map_name="Erangel_Main",
                            mode="squad-fpp",
                            rosters=rosters,
                        ),
                        [
                            {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                            {
                                "_T": "LogZeroRole",
                                "_D": "2026-12-01T00:00:05Z",
                                "character": None,
                            },
                            {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
                        ],
                    )
                    _write_bronze_pair(
                        data_root,
                        "steam",
                        id_absent,
                        _make_match_doc(
                            id_absent,
                            map_name="Erangel_Main",
                            mode="squad-fpp",
                            rosters=rosters,
                        ),
                        [
                            {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                            {"_T": "LogZeroRole", "_D": "2026-12-01T00:00:05Z"},
                            {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
                        ],
                    )

                    result = normalize_snapshot(data_root, out_root)
                    self._assert_quality_invariants(
                        list(read_table(result.path, "quality"))
                    )
                    cov = {
                        (c["feature"], c["event_type"]): c
                        for c in result.report["groups"][0]["coverage"]
                    }
                    for suffix in role_features:
                        self._assert_coverage_entry(
                            cov[(f"character_{suffix}", "LogZeroRole")],
                            input_count=2,
                            accepted_count=0,
                            rejected_count=2,
                            reasons={"no_character": 2},
                            eligible_matches=0,
                        )

    def test_cross_match_combined_intra_inter_gaps_and_group_isolation(self):
        # CR-006-09: combined intra-match + cross-match missing roles, domain failures,
        # rejected events, declared roles without double-counting, and cross-group isolation
        rosters = [
            {
                "id": "r1",
                "team_id": 1,
                "rank": 1,
                "participants": [
                    {"id": "p1", "account_id": "account.c1", "survival": 90.0}
                ],
            },
            {
                "id": "r2",
                "team_id": 2,
                "rank": 2,
                "participants": [
                    {"id": "p2", "account_id": "account.c2", "survival": 60.0}
                ],
            },
        ]

        t_intra = [
            {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
            {
                "_T": "LogCustomCombo",
                "_D": "2026-12-01T00:00:01Z",
                "character": _actor(1, "account.c1", (3000, 4000, 0)),
            },
            {"_T": "LogCustomCombo", "_D": "2026-12-01T00:00:02Z"},
            {"_T": "LogOtherNew", "_D": "2026-12-01T00:00:03Z"},
            _damage_event(
                "2026-12-01T00:00:04Z",
                _actor(1, "account.c1", (1000, 1000, 0)),
                _actor(2, "account.c2", (3000, 1000, 0)),
                damage=15,
            ),
            {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
        ]
        t_absent = [
            {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
            {"_T": "LogCustomCombo", "_D": "2026-12-01T00:00:01Z"},
            {"_T": "LogCustomCombo"},
            _damage_event(
                "2026-12-01T00:00:04Z",
                None,
                _actor(2, "account.c2", (3000, 1000, 0)),
                damage=10,
            ),
            {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
        ]
        t_invalid = [
            {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
            {
                "_T": "LogCustomCombo",
                "_D": "2026-12-01T00:00:01Z",
                "character": _actor(99, "account.unlinked", (-100, 0, 0)),
            },
            {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
        ]
        t_unkmap = [
            {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
            {
                "_T": "LogCustomCombo",
                "_D": "2026-12-01T00:00:01Z",
                "character": _actor(1, "account.c1", (3000, 4000, 0)),
            },
            {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
        ]
        t_iso = [
            {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
            {"_T": "LogCustomCombo", "_D": "2026-12-01T00:00:01Z"},
            {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
        ]

        order_specs = {
            "intra_first": (
                ("ord-1-intra", "Erangel_Main", t_intra),
                ("ord-2-absent", "Erangel_Main", t_absent),
                ("ord-3-invalid", "Erangel_Main", t_invalid),
                ("ord-4-unkmap", "MysteryIsland_Main", t_unkmap),
            ),
            "absent_first": (
                ("ord-1-absent", "Erangel_Main", t_absent),
                ("ord-2-invalid", "Erangel_Main", t_invalid),
                ("ord-3-unkmap", "MysteryIsland_Main", t_unkmap),
                ("ord-4-intra", "Erangel_Main", t_intra),
            ),
        }

        with tempfile.TemporaryDirectory() as tmp:
            group_coverages = {}
            for order_name, matches_spec in order_specs.items():
                with self.subTest(order=order_name):
                    data_root = Path(tmp) / order_name / "data"
                    out_root = Path(tmp) / order_name / "out"

                    for mid, map_name, tel in matches_spec:
                        _write_bronze_pair(
                            data_root,
                            "steam",
                            mid,
                            _make_match_doc(
                                mid,
                                shard="steam",
                                map_name=map_name,
                                mode="squad-fpp",
                                match_type="official",
                                rosters=rosters,
                            ),
                            tel,
                        )

                    # Other groups with LogCustomCombo lacking character must stay isolated
                    _write_bronze_pair(
                        data_root,
                        "steam",
                        "iso-solo",
                        _make_match_doc(
                            "iso-solo",
                            shard="steam",
                            map_name="Erangel_Main",
                            mode="solo-fpp",
                            match_type="official",
                            rosters=rosters,
                        ),
                        t_iso,
                    )
                    _write_bronze_pair(
                        data_root,
                        "steam",
                        "iso-airoyale",
                        _make_match_doc(
                            "iso-airoyale",
                            shard="steam",
                            map_name="Erangel_Main",
                            mode="squad-fpp",
                            match_type="airoyale",
                            rosters=rosters,
                        ),
                        t_iso,
                    )
                    _write_bronze_pair(
                        data_root,
                        "tournament",
                        "iso-tourn",
                        _make_match_doc(
                            "iso-tourn",
                            shard="tournament",
                            map_name="Erangel_Main",
                            mode="squad-fpp",
                            match_type="official",
                            rosters=rosters,
                        ),
                        t_iso,
                    )

                    result = normalize_snapshot(data_root, out_root)
                    quality = list(read_table(result.path, "quality"))
                    self._assert_quality_invariants(quality)
                    self._assert_fk_invariants(result.path)

                    groups = {
                        (
                            g["shard"],
                            g["source_type"],
                            g["mode"],
                            g["match_type"],
                        ): g
                        for g in result.report["groups"]
                    }
                    main_group = groups[("steam", "steam", "squad-fpp", "official")]
                    self.assertEqual(main_group["match_count"], 4)
                    cov = {
                        (c["feature"], c["event_type"]): c
                        for c in main_group["coverage"]
                    }
                    group_coverages[order_name] = main_group["coverage"]

                    # Total LogCustomCombo across 4 matches = 2 + 2 + 1 + 1 = 6
                    self._assert_coverage_entry(
                        cov[("event", "LogCustomCombo")],
                        input_count=6,
                        accepted_count=5,
                        rejected_count=1,
                        reasons={"missing_timestamp": 1},
                        eligible_matches=4,
                    )
                    self._assert_coverage_entry(
                        cov[("character_team", "LogCustomCombo")],
                        input_count=6,
                        accepted_count=2,
                        rejected_count=4,
                        reasons={"no_character": 3, "team_not_in_roster": 1},
                        eligible_matches=2,
                    )
                    self._assert_coverage_entry(
                        cov[("character_location", "LogCustomCombo")],
                        input_count=6,
                        accepted_count=2,
                        rejected_count=4,
                        reasons={"no_character": 3, "outside_map": 1},
                        eligible_matches=2,
                    )
                    self._assert_coverage_entry(
                        cov[("character_location_in_map", "LogCustomCombo")],
                        input_count=6,
                        accepted_count=1,
                        rejected_count=5,
                        reasons={
                            "map_bounds_unknown": 1,
                            "no_character": 3,
                            "outside_map": 1,
                        },
                        eligible_matches=1,
                    )
                    self._assert_coverage_entry(
                        cov[("character_player", "LogCustomCombo")],
                        input_count=6,
                        accepted_count=2,
                        rejected_count=4,
                        reasons={
                            "no_character": 3,
                            "player_not_in_participants": 1,
                        },
                        eligible_matches=2,
                    )

                    # Other event type in same group never inherits character role
                    self.assertNotIn(("character_team", "LogOtherNew"), cov)
                    self.assertEqual(
                        cov[("event", "LogOtherNew")]["input_count"], 1
                    )

                    # Declared roles on LogPlayerTakeDamage are never double-filled
                    self._assert_coverage_entry(
                        cov[("attacker_team", "LogPlayerTakeDamage")],
                        input_count=2,
                        accepted_count=1,
                        rejected_count=1,
                        reasons={"no_attacker": 1},
                        eligible_matches=1,
                    )
                    self._assert_coverage_entry(
                        cov[("victim_team", "LogPlayerTakeDamage")],
                        input_count=2,
                        accepted_count=2,
                        rejected_count=0,
                        reasons={},
                        eligible_matches=2,
                    )

                    # Other groups remain completely isolated with no fabricated role rows
                    for iso_key in (
                        ("steam", "steam", "solo-fpp", "official"),
                        ("steam", "steam", "squad-fpp", "airoyale"),
                        ("tournament", "tournament", "squad-fpp", "official"),
                    ):
                        iso_grp = groups[iso_key]
                        self.assertEqual(iso_grp["match_count"], 1)
                        iso_cov = {
                            (c["feature"], c["event_type"]): c
                            for c in iso_grp["coverage"]
                        }
                        self._assert_coverage_entry(
                            iso_cov[("event", "LogCustomCombo")],
                            input_count=1,
                            accepted_count=1,
                            rejected_count=0,
                            reasons={},
                            eligible_matches=1,
                        )
                        self.assertNotIn(
                            ("character_team", "LogCustomCombo"), iso_cov
                        )

            self.assertEqual(
                group_coverages["intra_first"],
                group_coverages["absent_first"],
            )


if __name__ == "__main__":
    unittest.main()
