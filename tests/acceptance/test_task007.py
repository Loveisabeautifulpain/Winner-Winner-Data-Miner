import hashlib
import json
import math
import os
import shutil
import sys
import tempfile
import unittest
from collections import defaultdict
from decimal import Decimal
from pathlib import Path
from unittest import mock

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipelines.normalize import (
    PRIMARY_KEYS,
    SCHEMAS,
    normalize_snapshot,
    player_key,
    read_table,
)
from pipelines.spark import (
    BATCH_VERSION,
    CELL_M,
    CODECS,
    GOLD_KEYS,
    GOLD_SCHEMAS,
    LAYOUTS,
    METRICS,
    UNAVAILABLE_METRICS,
    BatchError,
    compare_silver,
    compare_storage,
    order_sql,
    read_batch_table,
    run_batch,
    verify_batch,
)
from pipelines.spark import batch as spark_batch
from pipelines.spark import gold as spark_gold
from pipelines.spark.lake import open_session
from pipelines.spark.parity import load_reference
from pipelines.spark.silver import read_bronze

_ALL_TABLES = (*SCHEMAS, *GOLD_SCHEMAS)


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
                if person.get("account_id") is not None:
                    stats["playerId"] = person["account_id"]
                if person.get("survival") is not None:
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
        "gameMode": mode,
        "matchType": match_type,
        "duration": duration,
    }
    if created_at is not None:
        attributes["createdAt"] = created_at
    if map_name is not None:
        attributes["mapName"] = map_name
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
    weapon="WeapAK47_C",
    include_ts=True,
):
    event = {
        "_T": "LogPlayerTakeDamage",
        "attacker": attacker,
        "victim": victim,
        "damage": damage,
        "damageTypeCategory": category,
    }
    if weapon is not None:
        event["damageCauserName"] = weapon
    if include_ts:
        event["_D"] = ts
    return event


def _kill_event(ts, killer, victim, *, weapon="WeapAK47_C", finisher=None):
    event = {
        "_T": "LogPlayerKillV2",
        "_D": ts,
        "victim": victim,
        "killerDamageInfo": {"damageCauserName": weapon} if weapon is not None else {},
    }
    if killer is not None:
        event["killer"] = killer
    if finisher is not None:
        event["finisher"] = finisher
    return event


def _write_bronze_pair(
    data_root,
    shard,
    match_id,
    match_doc,
    telemetry_doc,
    *,
    match_raw=None,
    telemetry_raw=None,
    write_manifest=True,
):
    root = Path(data_root)
    if match_raw is None:
        match_raw = json.dumps(match_doc, separators=(",", ":")).encode("utf-8")
    if telemetry_raw is None:
        telemetry_raw = json.dumps(telemetry_doc, separators=(",", ":")).encode("utf-8")
    targets = [
        ("matches", match_raw),
        ("telemetry", telemetry_raw),
    ]
    if write_manifest:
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
        manifest_raw = (json.dumps(manifest, separators=(",", ":")) + "\n").encode("utf-8")
        targets.append(("manifests", manifest_raw))
    for kind, content in targets:
        path = root / "bronze" / kind / shard / f"{match_id}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)


def _collect_table(spark, batch_path, table):
    return [row.asDict(recursive=True) for row in read_batch_table(spark, batch_path, table).collect()]


def _collect_batch(spark, batch_path, tables=_ALL_TABLES):
    return {table: _collect_table(spark, batch_path, table) for table in tables}


def _index_by_pk(rows, table, pk_cols):
    by_pk = {}
    for row in rows:
        key = tuple(row[col] for col in pk_cols)
        if key in by_pk:
            raise AssertionError(f"duplicate PK in {table}: {key}")
        by_pk[key] = row
    return by_pk


def _row_equal(left, right):
    if left.keys() != right.keys():
        return False
    for key in left:
        a, b = left[key], right[key]
        if isinstance(a, float) and isinstance(b, float):
            if math.isnan(a) or math.isnan(b) or not math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-12):
                return False
        elif a != b:
            return False
    return True


class TestTask007Acceptance(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._spark_tmp = tempfile.TemporaryDirectory(prefix="wwdm-t007-spark-")
        cls._shared_tmp = tempfile.TemporaryDirectory(prefix="wwdm-t007-shared-")
        cls._rec_silver = {}
        cls._rec_gold = {}
        cls._rec_facts = None
        base = Path(cls._spark_tmp.name)
        warehouse = base / "warehouse"
        local_dir = base / "local"
        warehouse.mkdir()
        local_dir.mkdir()
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("wwdm-task007-acceptance")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.pyspark.python", sys.executable)
            .config("spark.pyspark.driver.python", sys.executable)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.warehouse.dir", str(warehouse))
            .config("spark.local.dir", str(local_dir))
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        try:
            shared_root = Path(cls._shared_tmp.name)
            cls._build_shared_analytics(shared_root / "analytics")
            cls._build_shared_reconcile(shared_root / "reconcile")
        except Exception:
            cls.tearDownClass()
            raise

    @classmethod
    def _build_shared_analytics(cls, root):
        data_root = root / "data"
        ref_root = root / "ref"
        out_root = root / "out"

        # 1. Two matches sharing team_id ("1" and "2") in Erangel_Main / squad-fpp
        m1_rosters = [
            {
                "id": "r1",
                "team_id": 1,
                "rank": 1,
                "participants": [
                    {"id": "p1", "account_id": "account.alpha1", "survival": 60.0},
                    {"id": "p1b", "account_id": "account.alpha2", "survival": 60.0},
                ],
            },
            {
                "id": "r2",
                "team_id": 2,
                "rank": 2,
                "participants": [
                    {"id": "p2", "account_id": "account.beta1", "survival": 45.0},
                    {"id": "p2_anon", "survival": 30.0},
                ],
            },
        ]
        m1_doc = _make_match_doc("m-team-1", created_at="2026-12-01T00:00:00Z", duration=60, rosters=m1_rosters)
        m1_tel = [
            {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
            {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:00Z", "phase": 1},
            _damage_event("2026-12-01T00:00:10Z", _actor(1, "account.alpha1", (0, 0, 0)), _actor(2, "account.beta1", (5000, 0, 0)), damage=40.0, weapon="WeapAK47_C"),
            _damage_event("2026-12-01T00:00:20Z", _actor(2, "account.beta1", (5000, 0, 0)), _actor(1, "account.alpha1", (0, 0, 0)), damage=25.0, weapon="WeapM24_C"),
            {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:30Z", "phase": 2},
            _kill_event("2026-12-01T00:00:40Z", _actor(1, "account.alpha1", (10000, 20000, 0)), _actor(2, "account.beta1", (15000, 20000, 0)), weapon="WeapAK47_C"),
            _damage_event("2026-12-01T00:00:45Z", _actor(1, "account.alpha1", (0, 0, 0)), _actor(1, "account.alpha2", (1000, 0, 0)), damage=99.0, weapon="WeapAK47_C"),
            {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
        ]
        _write_bronze_pair(data_root, "steam", "m-team-1", m1_doc, m1_tel)

        m2_rosters = [
            {"id": "q1r", "team_id": 1, "rank": 3, "participants": [{"id": "q1", "account_id": "account.gamma1", "survival": 90.0}]},
            {"id": "q2r", "team_id": 2, "rank": 1, "participants": [{"id": "q2", "account_id": "account.alpha1", "survival": 120.0}]},
        ]
        m2_doc = _make_match_doc("m-team-2", created_at="2026-12-02T00:00:00Z", duration=120, rosters=m2_rosters)
        m2_tel = [
            {"_T": "LogMatchStart", "_D": "2026-12-02T00:00:00Z"},
            {"_T": "LogPhaseChange", "_D": "2026-12-02T00:00:00Z", "phase": 1},
            _damage_event("2026-12-02T00:00:15Z", _actor(1, "account.gamma1", (0, 0, 0)), _actor(2, "account.alpha1", (2000, 0, 0)), damage=15.0, weapon="WeapMysterySkin_C"),
            _damage_event("2026-12-02T00:00:30Z", _actor(2, "account.alpha1", (2000, 0, 0)), _actor(1, "account.gamma1", (0, 0, 0)), damage=60.0, weapon="WeapHK416_C"),
            _kill_event("2026-12-02T00:00:35Z", _actor(2, "account.alpha1", (20000, 30000, 0)), _actor(1, "account.gamma1", (0, 0, 0)), weapon="WeapHK416_C"),
            _damage_event("2026-12-02T00:00:40Z", _actor(2, "account.alpha1", (0, 0, 0)), _actor(2, "account.alpha1", (0, 0, 0)), damage=50.0, weapon="ProjGrenade_C"),
            _damage_event("2026-12-02T00:00:45Z", None, _actor(2, "account.alpha1", (0, 0, 0)), damage=12.0, category="Damage_BlueZone", weapon=None),
            {"_T": "LogMatchEnd", "_D": "2026-12-02T00:02:00Z"},
        ]
        _write_bronze_pair(data_root, "steam", "m-team-2", m2_doc, m2_tel)

        # 2. CR-007-01 Scenario A (DihorOtok_Main / squad-fpp)
        rosters_a = [
            {"id": "ra1", "team_id": 1, "rank": 1, "participants": [{"id": "pa1", "account_id": "account.ca1", "survival": 60.0}]},
            {"id": "ra2", "team_id": 2, "rank": 2, "participants": [{"id": "pa2", "account_id": "account.ca2", "survival": 60.0}]},
        ]
        _write_bronze_pair(
            data_root,
            "steam",
            "m-cr01-a",
            _make_match_doc("m-cr01-a", map_name="DihorOtok_Main", mode="squad-fpp", duration=60, rosters=rosters_a),
            [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:00Z", "phase": 1},
                _damage_event("2026-12-01T00:00:10Z", _actor(1, "account.ca1", (0, 0, 0)), _actor(2, "account.ca2", (500, 0, 0)), damage=10.0, weapon="WeapAK47_C"),
                _damage_event("2026-12-01T00:00:20Z", _actor(2, "account.ca2", (0, 0, 0)), _actor(1, "account.ca1", (6000, 0, 0)), damage=20.0, weapon="WeapM24_C"),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ],
        )

        # 3. CR-007-01 Scenario B (Tiger_Main / squad-fpp)
        rosters_b = [
            {
                "id": "rb1",
                "team_id": 1,
                "rank": 1,
                "participants": [
                    {"id": "pb1a", "account_id": "account.cb1a", "survival": 120.0},
                    {"id": "pb1b", "account_id": "account.cb1b", "survival": 120.0},
                ],
            },
            {
                "id": "rb2",
                "team_id": 2,
                "rank": 2,
                "participants": [
                    {"id": "pb2a", "account_id": "account.cb2a", "survival": 40.0},
                    {"id": "pb2b", "account_id": "account.cb2b", "survival": 80.0},
                    {"id": "pb2c", "account_id": "account.cb2c", "survival": 90.0},
                ],
            },
        ]
        _write_bronze_pair(
            data_root,
            "steam",
            "m-cr01-b",
            _make_match_doc("m-cr01-b", map_name="Tiger_Main", mode="squad-fpp", duration=120, rosters=rosters_b),
            [
                {"_T": "LogMatchStart", "_D": "2026-12-01T01:00:00Z"},
                {"_T": "LogPhaseChange", "_D": "2026-12-01T01:00:00Z", "phase": 1},
                _damage_event("2026-12-01T01:00:05Z", _actor(1, "account.cb1a", (0, 0, 0)), _actor(2, "account.cb2a", (500, 0, 0)), damage=10.0, weapon="WeapAK47_C"),
                _damage_event("2026-12-01T01:00:06Z", _actor(1, "account.cb1a", (0, 0, 0)), _actor(2, "account.cb2a", (500, 0, 0)), damage=10.0, weapon="WeapAK47_C"),
                _damage_event("2026-12-01T01:00:07Z", _actor(1, "account.cb1a", (0, 0, 0)), _actor(2, "account.cb2a", (500, 0, 0)), damage=10.0, weapon="WeapAK47_C"),
                _kill_event("2026-12-01T01:00:08Z", _actor(1, "account.cb1a", (0, 0, 0)), _actor(2, "account.cb2a", (500, 0, 0)), weapon="WeapAK47_C"),
                _damage_event("2026-12-01T01:00:10Z", _actor(1, "account.cb1b", (0, 0, 0)), _actor(2, "account.cb2b", (500, 0, 0)), damage=15.0, weapon="WeapHK416_C"),
                _damage_event("2026-12-01T01:00:12Z", _actor(2, "account.cb2b", (0, 0, 0)), _actor(1, "account.cb1a", (500, 0, 0)), damage=5.0, weapon="WeapMysterySkin_C"),
                _damage_event("2026-12-01T01:00:13Z", _actor(2, "account.cb2b", (0, 0, 0)), _actor(1, "account.cb1a", (500, 0, 0)), damage=5.0, weapon="WeapMysterySkin_C"),
                _kill_event("2026-12-01T01:00:14Z", _actor(2, "account.cb2b", (0, 0, 0)), _actor(1, "account.cb1a", (500, 0, 0)), weapon="WeapMysterySkin_C"),
                _damage_event("2026-12-01T01:00:20Z", _actor(2, "account.cb2b", (0, 0, 0)), _actor(1, "account.cb1b", (3000, 0, 0)), damage=8.0, weapon="WeapMysterySkin_C"),
                _damage_event("2026-12-01T01:00:21Z", _actor(2, "account.cb2b", (0, 0, 0)), _actor(1, "account.cb1b", (3000, 0, 0)), damage=8.0, weapon="WeapMysterySkin_C"),
                _damage_event("2026-12-01T01:00:30Z", _actor(1, "account.cb1b", (0, 0, 0)), _actor(2, "account.cb2c", None), damage=12.0, weapon="WeapAK47_C"),
                _kill_event("2026-12-01T01:00:40Z", _actor(1, "account.cb1b", (0, 0, 0)), _actor(2, "account.cb2c", (15000, 0, 0)), weapon="WeapM24_C"),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T01:02:00Z"},
            ],
        )

        # 4. CR-007-06 30-digit fractional timestamp boundaries (Baltic_Main / duo-fpp)
        frac_before = "0000001" + "0" * 22 + "4"
        frac_bound = "0000001" + "0" * 22 + "5"
        frac_after = "0000001" + "0" * 22 + "6"
        cls._cr06_start = f"2026-12-01T03:00:00.{frac_bound}Z"
        cls._cr06_end = f"2026-12-01T03:01:00.{frac_bound}Z"
        rosters_b6 = [
            {"id": "rb6_1", "team_id": 1, "rank": 1, "participants": [{"id": "pb6_1", "account_id": "account.b6_1", "survival": 60.0}]},
            {"id": "rb6_2", "team_id": 2, "rank": 2, "participants": [{"id": "pb6_2", "account_id": "account.b6_2", "survival": 60.0}]},
        ]
        _write_bronze_pair(
            data_root,
            "steam",
            "m-cr06-bounds",
            _make_match_doc("m-cr06-bounds", created_at="2026-12-01T03:00:00Z", map_name="Baltic_Main", mode="duo-fpp", duration=60, rosters=rosters_b6),
            [
                {"_T": "LogPhaseChange", "_D": "2026-12-01T03:00:00Z", "phase": 1},
                # Outside: 1e-30s after end_at
                _damage_event(f"2026-12-01T03:01:00.{frac_after}Z", _actor(1, "account.b6_1", (0, 0, 0)), _actor(2, "account.b6_2", (500, 0, 0)), damage=10.0, weapon="WeapAK47_C"),
                # Inside: exact start_at, placed before LogMatchStart in raw array
                _damage_event(cls._cr06_start, _actor(1, "account.b6_1", (0, 0, 0)), _actor(2, "account.b6_2", (500, 0, 0)), damage=10.0, weapon="WeapAK47_C"),
                {"_T": "LogMatchStart", "_D": cls._cr06_start},
                {"_T": "LogMatchEnd", "_D": cls._cr06_end},
                # Inside: exact end_at, placed after LogMatchEnd in raw array
                _damage_event(cls._cr06_end, _actor(1, "account.b6_1", (0, 0, 0)), _actor(2, "account.b6_2", (500, 0, 0)), damage=10.0, weapon="WeapAK47_C"),
                # Outside: 1e-30s before start_at
                _damage_event(f"2026-12-01T03:00:00.{frac_before}Z", _actor(1, "account.b6_1", (0, 0, 0)), _actor(2, "account.b6_2", (500, 0, 0)), damage=10.0, weapon="WeapAK47_C"),
            ],
        )

        cls._analytics_ref = normalize_snapshot(data_root, ref_root)
        cls._analytics_batch = run_batch(
            cls.spark, data_root, cls._analytics_ref.path, out_root, partitions=2, cut_partitions=5
        )
        cls._analytics_rows = _collect_batch(cls.spark, cls._analytics_batch.path)

    @classmethod
    def _build_shared_reconcile(cls, root):
        data_root = root / "data"
        ref_root = root / "ref"
        out_root = root / "out"

        # Covers CR-007-02 (per-table), CR-007-04 (survival 120/0/None + excluded + post-end),
        # CR-007-05 (finite & null shares + damage), and CR-007-07 (check_silver views).
        r_steam = [
            {
                "id": "rs1",
                "team_id": 1,
                "rank": 1,
                "participants": [
                    {"id": "ps1", "account_id": "account.rec_s1", "survival": 120.0},
                    {"id": "ps2", "account_id": "account.rec_s2", "survival": 0.0},
                ],
            },
            {
                "id": "rs2",
                "team_id": 2,
                "rank": 2,
                "participants": [
                    {"id": "ps3", "account_id": "account.rec_s3", "survival": None},
                ],
            },
        ]
        _write_bronze_pair(
            data_root,
            "steam",
            "m-rec-steam",
            _make_match_doc("m-rec-steam", shard="steam", map_name="Erangel_Main", mode="squad-fpp", duration=60, rosters=r_steam),
            [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:00Z", "phase": 1},
                _damage_event("2026-12-01T00:00:10Z", _actor(2, "account.rec_s3", (0, 0, 0)), _actor(1, "account.rec_s1", (6000, 0, 0)), damage=20.0, weapon="WeapM24_C"),
                _damage_event("2026-12-01T00:00:12Z", _actor(2, "account.rec_s3", (0, 0, 0)), _actor(1, "account.rec_s1", (500, 0, 0)), damage=5.0, weapon="WeapMysterySkin_C"),
                _damage_event("2026-12-01T00:00:15Z", _actor(1, "account.rec_s1", (0, 0, 0)), _actor(2, "account.rec_s3", (500, 0, 0)), damage=10.0, weapon="WeapAK47_C"),
                _damage_event("2026-12-01T00:00:20Z", None, _actor(1, "account.rec_s1", (0, 0, 0)), damage=15.0, category="Damage_BlueZone", weapon=None),
                _kill_event("2026-12-01T00:00:25Z", _actor(1, "account.rec_s1", (0, 0, 0)), _actor(2, "account.rec_s3", (500, 0, 0)), weapon="WeapAK47_C"),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
                _damage_event("2026-12-01T00:01:05Z", _actor(1, "account.rec_s1", (0, 0, 0)), _actor(2, "account.rec_s3", (500, 0, 0)), damage=10.0, weapon="WeapAK47_C"),
            ],
        )

        r_tourn = [
            {"id": "rt1", "team_id": 1, "rank": 1, "participants": [{"id": "pt1", "account_id": "account.rec_t1", "survival": 60.0}]},
            {"id": "rt2", "team_id": 2, "rank": 2, "participants": [{"id": "pt2", "account_id": "account.rec_t2", "survival": 45.0}]},
        ]
        _write_bronze_pair(
            data_root,
            "tournament",
            "m-rec-tourn",
            _make_match_doc("m-rec-tourn", shard="tournament", map_name="Desert_Main", mode="squad-fpp", duration=60, rosters=r_tourn),
            [
                {"_T": "LogMatchStart", "_D": "2026-12-01T01:00:00Z"},
                {"_T": "LogPhaseChange", "_D": "2026-12-01T01:00:00Z", "phase": 1},
                _damage_event("2026-12-01T01:00:10Z", _actor(1, "account.rec_t1", (0, 0, 0)), _actor(2, "account.rec_t2", (6000, 0, 0)), damage=40.0, weapon="WeapM24_C"),
                _kill_event("2026-12-01T01:00:20Z", _actor(1, "account.rec_t1", (0, 0, 0)), _actor(2, "account.rec_t2", (6000, 0, 0)), weapon="WeapM24_C"),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T01:01:00Z"},
            ],
        )

        cls._rec_data = data_root
        cls._rec_ref = normalize_snapshot(data_root, ref_root)
        cls._rec_batch = run_batch(cls.spark, data_root, cls._rec_ref.path, out_root, partitions=1)
        cls._rec_rows = _collect_batch(cls.spark, cls._rec_batch.path, tables=tuple(GOLD_SCHEMAS))

        cls._rec_session = open_session(cls.spark, 2)
        cls._rec_silver = {
            t: read_batch_table(cls._rec_session, cls._rec_batch.path, t).persist()
            for t in SCHEMAS
        }
        cls._rec_gold = {
            t: read_batch_table(cls._rec_session, cls._rec_batch.path, t).persist()
            for t in GOLD_SCHEMAS
        }
        spark_gold.create_views(cls._rec_session, cls._rec_silver)
        for t, frame in cls._rec_gold.items():
            frame.createOrReplaceTempView(t)
        spark_gold.reconcile(cls._rec_session)
        cls._rec_facts = cls._rec_session.table("silver_facts").persist()
        cls._rec_facts.createOrReplaceTempView("silver_facts")
        cls._rec_facts.count()

    @classmethod
    def tearDownClass(cls):
        try:
            if getattr(cls, "_rec_facts", None) is not None:
                cls._rec_facts.unpersist()
            for frame in (*getattr(cls, "_rec_silver", {}).values(), *getattr(cls, "_rec_gold", {}).values()):
                frame.unpersist()
        finally:
            try:
                if getattr(cls, "spark", None) is not None:
                    cls.spark.stop()
            finally:
                cls._shared_tmp.cleanup()
                cls._spark_tmp.cleanup()

    def _assert_no_staging(self, root):
        leftovers = [
            p.name
            for p in Path(root).iterdir()
            if p.name.startswith(".staging-") or p.name.startswith(".measure-")
        ]
        self.assertEqual(leftovers, [])

    def _assert_full_silver_parity(self, batch_path, reference_path, *, cached_rows=None):
        report = compare_silver(self.spark, batch_path, reference_path)
        self.assertTrue(report["equal"], msg=f"compare_silver failed: {report}")
        self.assertEqual(report["order_mismatches"], 0)
        for table in SCHEMAS:
            counts = report["tables"][table]
            for bad in ("missing", "extra", "changed", "duplicates"):
                self.assertEqual(counts[bad], 0, msg=f"{table} {bad}={counts[bad]}")
            expected = {
                tuple(row[col] for col in PRIMARY_KEYS[table]): row
                for row in read_table(reference_path, table)
            }
            rows = (
                cached_rows[table]
                if cached_rows is not None
                else _collect_table(self.spark, batch_path, table)
            )
            actual = _index_by_pk(rows, table, PRIMARY_KEYS[table])
            self.assertEqual(set(actual.keys()), set(expected.keys()), msg=f"PK mismatch in {table}")
            for pk, exp_row in expected.items():
                self.assertTrue(
                    _row_equal(actual[pk], exp_row),
                    msg=f"Row mismatch in {table} {pk}:\nexpected={exp_row}\nactual={actual[pk]}",
                )

    def _assert_all_tables_logical_equal(self, rows_a_by_table, rows_b_by_table):
        for table, pk_cols in (*PRIMARY_KEYS.items(), *GOLD_KEYS.items()):
            rows_a = _index_by_pk(rows_a_by_table[table], table, pk_cols)
            rows_b = _index_by_pk(rows_b_by_table[table], table, pk_cols)
            self.assertEqual(set(rows_a.keys()), set(rows_b.keys()), msg=f"PK diff in {table}")
            for pk in rows_a:
                self.assertTrue(
                    _row_equal(rows_a[pk], rows_b[pk]),
                    msg=f"Value diff in {table} {pk}: {rows_a[pk]} != {rows_b[pk]}",
                )

    def test_ac1_manifest_group_m_stable_sort_and_partition_cuts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_root = root / "data"
            ref_root = root / "ref"
            out_base = root / "out_base"
            out_cut = root / "out_cut"

            rosters_steam = [
                {"id": "r1", "team_id": 1, "rank": 1, "participants": [{"id": "p1", "account_id": "account.s1", "survival": 90.0}]},
                {"id": "r2", "team_id": 2, "rank": 2, "participants": [{"id": "p2", "account_id": "account.s2", "survival": 20.0}]},
                {"id": "r3", "team_id": 3, "rank": 3, "participants": [{"id": "p3", "account_id": "account.s3", "survival": 50.0}]},
            ]
            m_steam = _make_match_doc(
                "m-order", shard="steam", map_name="Erangel_Main", mode="squad-fpp", duration=90, rosters=rosters_steam
            )
            t_steam = [
                _damage_event("2026-12-01T00:00:12Z", _actor(3, "account.s3", (0, 0, 0)), _actor(2, "account.s2", (9000, 0, 0)), damage=10),
                {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:20Z", "phase": 2},
                _damage_event("2026-12-01T07:00:10.500+07:00", _actor(1, "account.s1", (0, 0, 0)), _actor(2, "account.s2", (3000, 0, 0)), damage=15),
                {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:10.5Z", "phase": 1},
                _damage_event("2026-12-01T00:00:10.500000123Z", _actor(2, "account.s2", (3000, 0, 0)), _actor(1, "account.s1", (0, 0, 0)), damage=12),
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                _damage_event(None, _actor(1, "account.s1"), _actor(2, "account.s2"), damage=10, include_ts=False),
                {"_T": "LogPlayerMakeGroggy", "_D": "2026-12-01T00:00:15Z", "attacker": _actor(1, "account.s1"), "victim": _actor(2, "account.s2"), "damageCauserName": "WeapHK416_C"},
                {"_T": "LogPlayerRevive", "_D": "2026-12-01T00:00:16Z", "reviver": _actor(2, "account.s2"), "victim": _actor(2, "account.s2")},
                _kill_event("2026-12-01T00:00:20Z", _actor(1, "account.s1", (10000, 10000, 0)), _actor(2, "account.s2", (15000, 10000, 0)), weapon="WeapAK47_C", finisher=_actor(1, "account.s1")),
                {"_T": "LogPlayerPosition", "_D": "2026-12-01T00:00:21Z", "character": _actor(1, "account.s1", (10000, 10000, 0))},
                {"_T": "LogGameStatePeriodic", "_D": "2026-12-01T00:00:22Z", "gameState": {"safetyZonePosition": {"x": 400000, "y": 400000, "z": 0}, "safetyZoneRadius": 100000}},
                {"_T": "LogCustomMystery", "_D": "2026-12-01T00:00:05Z", "extra": 1},
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:30Z"},
            ]
            _write_bronze_pair(data_root, "steam", "m-order", m_steam, t_steam)

            rosters_kakao = [
                {"id": "rk1", "team_id": 1, "rank": 1, "participants": [{"id": "pk1", "account_id": "account.k1", "survival": 60.0}]},
                {"id": "rk2", "team_id": 2, "rank": 2, "participants": [{"id": "pk2", "account_id": "account.k2", "survival": 55.0}]},
            ]
            m_kakao = _make_match_doc(
                "m-order", shard="kakao", map_name="Desert_Main", mode="duo-fpp", duration=60, rosters=rosters_kakao
            )
            t_kakao = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:00Z", "phase": 3},
                _damage_event("2026-12-01T00:00:10Z", _actor(1, "account.k1", (0, 0, 0)), _actor(2, "account.k2", (2000, 0, 0)), damage=33),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(data_root, "kakao", "m-order", m_kakao, t_kakao)

            m_bad = _make_match_doc("m-bad", shard="steam", rosters=rosters_steam)
            _write_bronze_pair(data_root, "steam", "m-bad", m_bad, {}, telemetry_raw=b'{"not":"an_array"}')

            _write_bronze_pair(
                data_root,
                "steam",
                "m-unmanifested",
                _make_match_doc("m-unmanifested", shard="steam", rosters=rosters_steam),
                [
                    {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                    _damage_event("2026-12-01T00:00:10Z", _actor(1, "account.s1"), _actor(2, "account.s2"), damage=99),
                    {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
                ],
                write_manifest=False,
            )

            ref = normalize_snapshot(data_root, ref_root)
            self.assertEqual(ref.report["normalized_matches"], 2)
            self.assertEqual(ref.report["failed_matches"], 1)

            raw = read_bronze(open_session(self.spark, 2), data_root, load_reference(ref.path).entries, 2)
            cut_parts = (
                raw.repartition(7)
                .where((F.col("shard") == "steam") & (F.col("match_id") == "m-order"))
                .select(F.spark_partition_id())
                .distinct()
                .count()
            )
            self.assertGreater(cut_parts, 1)

            base_res = run_batch(self.spark, data_root, ref.path, out_base, partitions=2, cut_partitions=None)
            cut_res = run_batch(self.spark, data_root, ref.path, out_cut, partitions=3, cut_partitions=7)

            self.assertEqual(cut_res.batch_id, base_res.batch_id)
            self.assertEqual(cut_res.manifest["batch_version"], BATCH_VERSION)
            self.assertEqual(cut_res.manifest["snapshot_id"], ref.snapshot_id)
            for key in ("python", "java", "spark", "scala"):
                self.assertTrue(cut_res.manifest["versions"].get(key))

            verify_batch(cut_res.path)
            self._assert_no_staging(out_cut)

            base_rows = _collect_batch(self.spark, base_res.path)
            cut_rows = _collect_batch(self.spark, cut_res.path)
            self._assert_full_silver_parity(cut_res.path, ref.path, cached_rows=cut_rows)
            self._assert_all_tables_logical_equal(base_rows, cut_rows)

            ordered = (
                read_batch_table(self.spark, cut_res.path, "events")
                .where((F.col("shard") == "steam") & (F.col("match_id") == "m-order"))
                .orderBy(*[F.expr(expr) for expr in order_sql()])
                .collect()
            )
            self.assertEqual(
                [r["event_index"] for r in ordered],
                [5, 12, 2, 3, 4, 0, 7, 8, 1, 9, 10, 11, 13],
            )
            self.assertEqual(
                [r["phase"] for r in ordered],
                ["unknown", "unknown", "unknown", "1", "1", "1", "1", "1", "2", "2", "2", "2", "2"],
            )

            matches_pk = set(_index_by_pk(cut_rows["matches"], "matches", PRIMARY_KEYS["matches"]))
            self.assertEqual(matches_pk, {("steam", "m-order"), ("kakao", "m-order")})
            for tbl in ("matches", "events", "rejects"):
                leaked = [r for r in cut_rows[tbl] if r["match_id"] == "m-unmanifested"]
                self.assertEqual(leaked, [], msg=f"unmanifested match leaked into {tbl}")
            bad_rejects = [r for r in cut_rows["rejects"] if r["match_id"] == "m-bad"]
            self.assertEqual(len(bad_rejects), 1)
            self.assertIsNone(bad_rejects[0]["event_index"])
            self.assertEqual(bad_rejects[0]["stage"], "telemetry")
            self.assertEqual(bad_rejects[0]["reason"], "invalid_schema")

    def test_ac2_f007_q8_distinct_damage_null_denominator_and_rerun(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_root = root / "data"
            ref_root = root / "ref"
            out_a = root / "out_a"
            out_b = root / "out_b"
            out_c = root / "out_c"

            for shard, dmg in (("steam", 10.0), ("kakao", 20.0)):
                rosters = [
                    {"id": "r1", "team_id": 1, "rank": 1, "participants": [{"id": "p1", "account_id": f"account.{shard}_a", "survival": 60.0}]},
                    {"id": "r2", "team_id": 2, "rank": 2, "participants": [{"id": "p2", "account_id": f"account.{shard}_b", "survival": 60.0}]},
                ]
                m_doc = _make_match_doc(
                    "f007-m1", shard=shard, map_name="Erangel_Main", mode="squad-fpp", duration=60, rosters=rosters
                )
                tel = [
                    {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                    {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:00Z", "phase": 1},
                    _damage_event(
                        "2026-12-01T00:00:10Z",
                        _actor(1, f"account.{shard}_a", (0, 0, 0)),
                        _actor(2, f"account.{shard}_b", (5000, 0, 0)),
                        damage=dmg,
                        weapon="WeapAK47_C",
                    ),
                    {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
                ]
                _write_bronze_pair(data_root, shard, "f007-m1", m_doc, tel)

            rosters_zero = [
                {"id": "rz1", "team_id": 1, "rank": 1, "participants": [{"id": "pz1", "account_id": "account.z1", "survival": 60.0}]},
                {"id": "rz2", "team_id": 2, "rank": 2, "participants": [{"id": "pz2", "account_id": "account.z2", "survival": 60.0}]},
            ]
            _write_bronze_pair(
                data_root,
                "steam",
                "f007-nohit",
                _make_match_doc("f007-nohit", shard="steam", map_name="Desert_Main", mode="solo-fpp", duration=60, rosters=rosters_zero),
                [
                    {"_T": "LogMatchStart", "_D": "2026-12-01T01:00:00Z"},
                    {"_T": "LogMatchEnd", "_D": "2026-12-01T01:01:00Z"},
                ],
            )
            _write_bronze_pair(
                data_root,
                "steam",
                "f007-noend",
                _make_match_doc("f007-noend", shard="steam", map_name="Savage_Main", mode="duo-fpp", duration=60, rosters=rosters_zero),
                [
                    {"_T": "LogMatchStart", "_D": "2026-12-01T02:00:00Z"},
                    _damage_event("2026-12-01T02:00:10Z", _actor(1, "account.z1", (0, 0, 0)), _actor(2, "account.z2", (1000, 0, 0)), damage=15.0, weapon="WeapM24_C"),
                ],
            )

            ref = normalize_snapshot(data_root, ref_root)
            run1 = run_batch(self.spark, data_root, ref.path, out_a, partitions=2, codec="snappy", layout="month")
            self.assertFalse(run1.reused)

            run2 = run_batch(self.spark, data_root, ref.path, out_a, partitions=2, codec="snappy", layout="month")
            self.assertTrue(run2.reused)
            self.assertEqual(run2.batch_id, run1.batch_id)
            self.assertEqual(run2.manifest["tables"], run1.manifest["tables"])

            run3 = run_batch(self.spark, data_root, ref.path, out_b, partitions=5, cut_partitions=4, codec="snappy", layout="month")
            self.assertEqual(run3.batch_id, run1.batch_id)

            run4 = run_batch(self.spark, data_root, ref.path, out_c, partitions=3, codec="zstd", layout="day")
            self.assertNotEqual(run4.batch_id, run1.batch_id)

            rows1 = _collect_batch(self.spark, run1.path)
            rows3 = _collect_batch(self.spark, run3.path)
            rows4 = _collect_batch(self.spark, run4.path)
            self._assert_all_tables_logical_equal(rows1, rows3)
            self._assert_all_tables_logical_equal(rows1, rows4)

            combat = _index_by_pk(rows1["combat_statistics"], "combat_statistics", GOLD_KEYS["combat_statistics"])
            f007_steam = combat[(ref.snapshot_id, "steam", None, "steam", "Erangel_Main", "squad-fpp", "*", None)]
            f007_kakao = combat[(ref.snapshot_id, "unknown", None, "kakao", "Erangel_Main", "squad-fpp", "*", None)]
            self.assertEqual(f007_steam["match_count"] + f007_kakao["match_count"], 2)
            self.assertAlmostEqual(f007_steam["damage"] + f007_kakao["damage"], 30.0)
            self.assertEqual(f007_steam["kills"] + f007_kakao["kills"], 0)

            weapon = _index_by_pk(rows1["weapon_statistics"], "weapon_statistics", GOLD_KEYS["weapon_statistics"])
            for shard, src, dmg in (("steam", "steam", 10.0), ("kakao", "unknown", 20.0)):
                w_row = weapon[(ref.snapshot_id, src, None, shard, "Erangel_Main", "squad-fpp", "*", "WeapAK47_C", "*")]
                self.assertEqual(w_row["match_count"], 1)
                self.assertEqual(w_row["hits"], 1)
                self.assertEqual(w_row["kills"], 0)
                self.assertEqual(w_row["known_hits"], 1)
                self.assertEqual(w_row["known_kills"], 0)
                self.assertAlmostEqual(w_row["damage"], dmg)
                self.assertAlmostEqual(w_row["hit_share"], 1.0)
                self.assertIsNone(w_row["kill_share"])

            nohit = combat[(ref.snapshot_id, "steam", None, "steam", "Desert_Main", "solo-fpp", "*", None)]
            self.assertEqual(nohit["match_count"], 1)
            self.assertEqual(nohit["hits"], 0)
            self.assertIsNone(nohit["damage_per_hit"])

            noend = combat[(ref.snapshot_id, "steam", None, "steam", "Savage_Main", "duo-fpp", "*", None)]
            self.assertEqual(noend["match_count"], 1)
            self.assertEqual(noend["hits"], 1)
            self.assertIsNone(noend["observed_s"])
            self.assertIsNone(noend["hits_per_minute"])

    def test_ac2_hand_calculated_two_matches_shared_team_id(self):
        ref = self._analytics_ref
        rows = self._analytics_rows
        self._assert_full_silver_parity(self._analytics_batch.path, ref.path, cached_rows=rows)

        teams = _index_by_pk(rows["team_statistics"], "team_statistics", GOLD_KEYS["team_statistics"])
        whole_teams = {
            (r["match_id"], r["team_id"]): r
            for r in teams.values()
            if r["map"] == "Erangel_Main" and r["mode"] == "squad-fpp" and r["phase"] == "*"
        }
        self.assertEqual(
            set(whole_teams.keys()),
            {("m-team-1", "1"), ("m-team-1", "2"), ("m-team-2", "1"), ("m-team-2", "2")},
        )
        for key, (exp_k, exp_d, exp_r) in {
            ("m-team-1", "1"): (1, 40.0, 1),
            ("m-team-1", "2"): (0, 25.0, 2),
            ("m-team-2", "1"): (0, 15.0, 3),
            ("m-team-2", "2"): (1, 60.0, 1),
        }.items():
            row = whole_teams[key]
            self.assertEqual(
                (row["kills"], row["rank"], row["match_count"], row["eligible_count"], row["missing_count"]),
                (exp_k, exp_r, 1, 1, 0),
            )
            self.assertAlmostEqual(row["damage"], exp_d)

        players = _index_by_pk(rows["player_statistics"], "player_statistics", GOLD_KEYS["player_statistics"])
        for row in players.values():
            self.assertNotEqual(row["player_key"], "unknown")
            self.assertIsNotNone(row["player_key"])
        cohort = (ref.snapshot_id, "steam", None, "steam", "Erangel_Main", "squad-fpp", "*")
        self.assertEqual(
            {k[-1] for k in players if k[:-1] == cohort},
            {
                player_key("steam", "account.alpha1"),
                player_key("steam", "account.alpha2"),
                player_key("steam", "account.beta1"),
                player_key("steam", "account.gamma1"),
            },
        )
        a1 = players[cohort + (player_key("steam", "account.alpha1"),)]
        self.assertEqual((a1["kills"], a1["deaths"], a1["match_count"]), (2, 0, 2))
        self.assertAlmostEqual(a1["damage"], 100.0)
        a2 = players[cohort + (player_key("steam", "account.alpha2"),)]
        self.assertEqual((a2["kills"], a2["deaths"], a2["match_count"]), (0, 0, 1))
        self.assertAlmostEqual(a2["damage"], 0.0)
        b1 = players[cohort + (player_key("steam", "account.beta1"),)]
        self.assertEqual((b1["kills"], b1["deaths"], b1["match_count"]), (0, 1, 1))
        self.assertAlmostEqual(b1["damage"], 25.0)
        g1 = players[cohort + (player_key("steam", "account.gamma1"),)]
        self.assertEqual((g1["kills"], g1["deaths"], g1["match_count"]), (0, 1, 1))
        self.assertAlmostEqual(g1["damage"], 15.0)

        combat = _index_by_pk(rows["combat_statistics"], "combat_statistics", GOLD_KEYS["combat_statistics"])
        c_all = combat[(ref.snapshot_id, "steam", None, "steam", "Erangel_Main", "squad-fpp", "*", None)]
        self.assertEqual((c_all["match_count"], c_all["roster_valid_matches"], c_all["hits"], c_all["kills"]), (2, 2, 4, 2))
        self.assertAlmostEqual(c_all["damage"], 140.0)
        self.assertAlmostEqual(c_all["damage_per_hit"], 35.0)
        self.assertAlmostEqual(c_all["observed_s"], 180.0)
        self.assertAlmostEqual(c_all["hits_per_minute"], 4.0 * 60.0 / 180.0)

        c_p1 = combat[(ref.snapshot_id, "steam", None, "steam", "Erangel_Main", "squad-fpp", "1", None)]
        self.assertEqual((c_p1["match_count"], c_p1["hits"], c_p1["kills"]), (2, 4, 1))
        self.assertAlmostEqual(c_p1["observed_s"], 150.0)
        self.assertAlmostEqual(c_p1["hits_per_minute"], 4.0 * 60.0 / 150.0)

        c_p2 = combat[(ref.snapshot_id, "steam", None, "steam", "Erangel_Main", "squad-fpp", "2", None)]
        self.assertEqual((c_p2["match_count"], c_p2["hits"], c_p2["kills"]), (1, 0, 1))
        self.assertIsNone(c_p2["damage_per_hit"])
        self.assertAlmostEqual(c_p2["observed_s"], 30.0)
        self.assertAlmostEqual(c_p2["hits_per_minute"], 0.0)

    def test_ac2_cr007_01_weapon_shares_per_distance_bin_unknown_and_zero_denom(self):
        ref = self._analytics_ref
        weapons = _index_by_pk(
            self._analytics_rows["weapon_statistics"], "weapon_statistics", GOLD_KEYS["weapon_statistics"]
        )

        cohort_a = (ref.snapshot_id, "steam", None, "steam", "DihorOtok_Main", "squad-fpp", "*")
        actual_a = {k[-2:]: v for k, v in weapons.items() if k[:-2] == cohort_a}
        expected_a = {
            ("WeapAK47_C", "[0,10)"): (1, 0, 10.0, 1, 0, 1.0, None, 1, 0),
            ("WeapM24_C", "[50,100)"): (1, 0, 20.0, 1, 0, 1.0, None, 1, 0),
            ("WeapAK47_C", "*"): (1, 0, 10.0, 2, 0, 0.5, None, 1, 0),
            ("WeapM24_C", "*"): (1, 0, 20.0, 2, 0, 0.5, None, 1, 0),
        }
        self.assertEqual(set(actual_a.keys()), set(expected_a.keys()))
        for key, (eh, ek, ed, ekh, ekk, ehs, _eks, eel, ems) in expected_a.items():
            row = actual_a[key]
            self.assertEqual(
                (row["hits"], row["kills"], row["known_hits"], row["known_kills"], row["eligible_count"], row["missing_count"]),
                (eh, ek, ekh, ekk, eel, ems),
                msg=f"Scenario A mismatch on {key}: {row}",
            )
            self.assertAlmostEqual(row["damage"], ed)
            self.assertAlmostEqual(row["hit_share"], ehs)
            self.assertIsNone(row["kill_share"])

        cohort_b = (ref.snapshot_id, "steam", None, "steam", "Tiger_Main", "squad-fpp", "*")
        actual_b = {k[-2:]: v for k, v in weapons.items() if k[:-2] == cohort_b}
        expected_b = {
            ("WeapAK47_C", "[0,10)"): (3, 1, 30.0, 4, 1, 0.75, 1.0, 4, 0),
            ("WeapHK416_C", "[0,10)"): (1, 0, 15.0, 4, 1, 0.25, 0.0, 1, 0),
            ("unknown", "[0,10)"): (2, 1, 10.0, 4, 1, None, None, 0, 3),
            ("unknown", "[25,50)"): (2, 0, 16.0, 0, 0, None, None, 0, 2),
            ("WeapAK47_C", "unknown"): (1, 0, 12.0, 1, 0, 1.0, None, 0, 1),
            ("WeapM24_C", "[100,200)"): (0, 1, 0.0, 0, 1, None, 1.0, 1, 0),
            ("WeapAK47_C", "*"): (4, 1, 42.0, 5, 2, 0.8, 0.5, 5, 0),
            ("WeapHK416_C", "*"): (1, 0, 15.0, 5, 2, 0.2, 0.0, 1, 0),
            ("WeapM24_C", "*"): (0, 1, 0.0, 5, 2, 0.0, 0.5, 1, 0),
            ("unknown", "*"): (4, 1, 26.0, 5, 2, None, None, 0, 5),
        }
        self.assertEqual(set(actual_b.keys()), set(expected_b.keys()))
        for key, (eh, ek, ed, ekh, ekk, ehs, eks, eel, ems) in expected_b.items():
            row = actual_b[key]
            self.assertEqual(
                (row["hits"], row["kills"], row["known_hits"], row["known_kills"], row["eligible_count"], row["missing_count"]),
                (eh, ek, ekh, ekk, eel, ems),
                msg=f"Scenario B mismatch on {key}: {row}",
            )
            self.assertAlmostEqual(row["damage"], ed)
            if ehs is None:
                self.assertIsNone(row["hit_share"], msg=f"hit_share should be None on {key}")
            else:
                self.assertAlmostEqual(row["hit_share"], ehs, msg=f"hit_share mismatch on {key}")
            if eks is None:
                self.assertIsNone(row["kill_share"], msg=f"kill_share should be None on {key}")
            else:
                self.assertAlmostEqual(row["kill_share"], eks, msg=f"kill_share mismatch on {key}")

    def test_ac2_cr007_06_submicrosecond_30_digit_time_boundaries(self):
        ref = self._analytics_ref
        rows = self._analytics_rows

        events_b6 = {
            r["event_index"]: r
            for r in rows["events"]
            if r["match_id"] == "m-cr06-bounds"
        }
        self.assertEqual(len(events_b6), 7)
        self.assertEqual(events_b6[2]["event_at"], self._cr06_start)
        self.assertEqual(events_b6[5]["event_at"], self._cr06_end)

        density = {
            (r["phase"], r["dimension"]): (r["n"], r["value"])
            for r in rows["contributions"]
            if r["match_id"] == "m-cr06-bounds" and r["metric"] == "combat_density"
        }
        self.assertEqual(
            density,
            {
                ("1", "observed"): (2, Decimal("60.000000000")),
                ("1", "unknown"): (2, None),
            },
        )

        combat = _index_by_pk(rows["combat_statistics"], "combat_statistics", GOLD_KEYS["combat_statistics"])
        for phase in ("1", "*"):
            row = combat[(ref.snapshot_id, "steam", None, "steam", "Baltic_Main", "duo-fpp", phase, None)]
            self.assertEqual((row["match_count"], row["roster_valid_matches"], row["hits"], row["kills"], row["observed_hits"]), (1, 1, 4, 0, 2))
            self.assertAlmostEqual(row["damage"], 40.0)
            self.assertAlmostEqual(row["damage_per_hit"], 10.0)
            self.assertAlmostEqual(row["observed_s"], 60.0)
            self.assertAlmostEqual(row["hits_per_minute"], 2.0)

    def test_ac3_contributions_reconciliation_and_unavailable_rule(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_root = root / "data"
            ref_root = root / "ref"
            out_root = root / "out"

            r_erangel = [
                {"id": "r1", "team_id": 1, "rank": 1, "participants": [{"id": "p1", "account_id": "account.e1", "survival": 60.0}]},
                {"id": "r2", "team_id": 2, "rank": 2, "participants": [{"id": "p2", "account_id": "account.e2", "survival": 45.0}]},
            ]
            _write_bronze_pair(
                data_root,
                "steam",
                "m-erangel",
                _make_match_doc("m-erangel", map_name="Erangel_Main", mode="squad-fpp", duration=60, rosters=r_erangel),
                [
                    {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                    {"_T": "LogPhaseChange", "_D": "2026-12-01T00:00:00Z", "phase": 1},
                    _damage_event("2026-12-01T00:00:10Z", _actor(1, "account.e1", (0, 0, 0)), _actor(2, "account.e2", (5000, 0, 0)), damage=30.0, weapon="WeapAK47_C"),
                    _kill_event("2026-12-01T00:00:20Z", _actor(1, "account.e1", (10000, 20000, 0)), _actor(2, "account.e2", (15000, 20000, 0)), weapon="WeapAK47_C"),
                    {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
                ],
            )

            r_nomap = [
                {"id": "rn1", "team_id": 1, "rank": 1, "participants": [{"id": "pn1", "account_id": "account.u1", "survival": 50.0}]},
                {"id": "rn2", "team_id": 2, "rank": 2, "participants": [{"id": "pn2", "account_id": "account.u2", "survival": 40.0}]},
            ]
            _write_bronze_pair(
                data_root,
                "steam",
                "m-nomap",
                _make_match_doc("m-nomap", map_name=None, mode="duo-fpp", duration=60, rosters=r_nomap),
                [
                    {"_T": "LogMatchStart", "_D": "2026-12-01T01:00:00Z"},
                    {"_T": "LogPhaseChange", "_D": "2026-12-01T01:00:00Z", "phase": 2},
                    _damage_event("2026-12-01T01:00:10Z", _actor(1, "account.u1", (0, 0, 0)), _actor(2, "account.u2", (2000, 0, 0)), damage=25.0, weapon="WeapM24_C"),
                    _kill_event("2026-12-01T01:00:20Z", None, _actor(2, "account.u2", None), weapon=None),
                    {"_T": "LogMatchEnd", "_D": "2026-12-01T01:01:00Z"},
                ],
            )

            _write_bronze_pair(
                data_root,
                "steam",
                "m-training",
                _make_match_doc("m-training", map_name="Range_Main", mode="training", match_type="training", duration=60, rosters=[]),
                [
                    {"_T": "LogMatchStart", "_D": "2026-12-01T02:00:00Z"},
                    _damage_event("2026-12-01T02:00:10Z", _actor(1, "account.t1", (0, 0, 0)), _actor(2, "account.t2", (1000, 0, 0)), damage=20.0, weapon="WeapHK416_C"),
                    {"_T": "LogMatchEnd", "_D": "2026-12-01T02:01:00Z"},
                ],
            )

            ref = normalize_snapshot(data_root, ref_root)
            res = run_batch(self.spark, data_root, ref.path, out_root, partitions=2)
            gold_rows = _collect_batch(
                self.spark, res.path, tables=("contributions", "combat_statistics", "tournament_statistics")
            )
            contribs = gold_rows["contributions"]
            present_metrics = {r["metric"] for r in contribs}
            self.assertTrue(set(METRICS.keys()).issubset(present_metrics))
            self.assertTrue(set(UNAVAILABLE_METRICS).issubset(present_metrics))

            s_matches = {(r["shard"], r["match_id"]): r for r in read_table(ref.path, "matches")}
            s_participants = list(read_table(ref.path, "participants"))
            s_teams = list(read_table(ref.path, "teams"))
            s_events = list(read_table(ref.path, "events"))
            s_kills = list(read_table(ref.path, "kill_events"))
            event_phase = {(r["shard"], r["match_id"], r["event_index"]): r["phase"] for r in s_events}
            person_team = {
                (r["shard"], r["match_id"], r["player_key"]): r["team_id"]
                for r in s_participants
                if r["player_key"] is not None
            }

            basis_n = defaultdict(int)
            basis_val = defaultdict(Decimal)
            survival_val = defaultdict(Decimal)
            for (sh, _), m in s_matches.items():
                mp, md = m["map"] or "unknown", m["mode"] or "unknown"
                basis_n[("matches", sh, mp, md, "*")] += 1
            for p in s_participants:
                m = s_matches[(p["shard"], p["match_id"])]
                cohort = (p["shard"], m["map"] or "unknown", m["mode"] or "unknown", "*")
                basis_n[("participants",) + cohort] += 1
                if p["survival_s"] is not None:
                    survival_val[cohort] += Decimal(str(p["survival_s"]))
            for t in s_teams:
                m = s_matches[(t["shard"], t["match_id"])]
                basis_n[("teams", t["shard"], m["map"] or "unknown", m["mode"] or "unknown", "*")] += 1
            for e in s_events:
                m = s_matches[(e["shard"], e["match_id"])]
                cohort = (e["shard"], m["map"] or "unknown", m["mode"] or "unknown", e["phase"])
                if e["event_type"] == "LogPlayerTakeDamage":
                    basis_n[("damage_events",) + cohort] += 1
                    if e["valid_for_combat"]:
                        basis_n[("hits",) + cohort] += 1
                        basis_val[("hits",) + cohort] += Decimal(str(e["damage"]))
            for k in s_kills:
                m = s_matches[(k["shard"], k["match_id"])]
                ph = event_phase[(k["shard"], k["match_id"], k["event_index"])]
                cohort = (k["shard"], m["map"] or "unknown", m["mode"] or "unknown", ph)
                basis_n[("deaths",) + cohort] += 1
                kt = person_team.get((k["shard"], k["match_id"], k["killer_key"]))
                vt = person_team.get((k["shard"], k["match_id"], k["victim_key"]))
                if m["roster_valid"] and k["killer_key"] != k["victim_key"] and kt is not None and vt is not None and kt != vt:
                    basis_n[("kills",) + cohort] += 1

            got_n = defaultdict(int)
            got_val = defaultdict(Decimal)
            for r in contribs:
                if r["status"] != "available":
                    continue
                key = (r["metric"], r["shard"], r["map"], r["mode"], r["phase"])
                got_n[key] += r["n"]
                if r["value"] is not None:
                    got_val[key] += r["value"]

            for metric, (basis, valued) in METRICS.items():
                expected_keys = {k[1:] for k in basis_n if k[0] == basis}
                actual_keys = {k[1:] for k in got_n if k[0] == metric and got_n[k] > 0}
                self.assertEqual(actual_keys, expected_keys, msg=f"cohort mismatch for {metric}")
                for cohort in expected_keys:
                    self.assertEqual(got_n[(metric,) + cohort], basis_n[(basis,) + cohort], msg=f"n mismatch for {metric} {cohort}")
                    if valued:
                        self.assertEqual(got_val[(metric,) + cohort], basis_val[(basis,) + cohort], msg=f"value mismatch for {metric} {cohort}")
            for cohort, exp_surv in survival_val.items():
                self.assertEqual(got_val[("survival",) + cohort], exp_surv)

            kill_cells = {r["dimension"] for r in contribs if r["metric"] == "kill_location"}
            death_cells = {r["dimension"] for r in contribs if r["metric"] == "death_location"}
            self.assertEqual(CELL_M, 100)
            self.assertEqual(kill_cells, {"1:2"})
            self.assertEqual(death_cells, {"1:2", "unknown"})

            unavail_rows = [r for r in contribs if r["metric"] in UNAVAILABLE_METRICS]
            self.assertEqual(len(unavail_rows), len(s_matches) * len(UNAVAILABLE_METRICS))
            for r in unavail_rows:
                self.assertEqual(r["status"], "unavailable")
                self.assertEqual(r["reason"], "rule_not_run")
                self.assertIsNone(r["n"])
                self.assertIsNone(r["value"])

            combat = _index_by_pk(gold_rows["combat_statistics"], "combat_statistics", GOLD_KEYS["combat_statistics"])
            for r in combat.values():
                self.assertEqual(r["episode_status"], "unavailable")
                self.assertEqual(r["episode_reason"], "rule_not_run")
                for col in ("rule_version", "episode_count", "candidate_count", "negative_count", "ambiguous_count", "candidate_rate", "coverage"):
                    self.assertIsNone(r[col])

            c_unknown_map = combat[(ref.snapshot_id, "steam", None, "steam", "unknown", "duo-fpp", "*", None)]
            c_total_all = combat[(ref.snapshot_id, "steam", None, "steam", "*", "*", "*", None)]
            self.assertEqual(c_unknown_map["match_count"], 1)
            self.assertAlmostEqual(c_unknown_map["damage"], 25.0)
            self.assertEqual((c_total_all["match_count"], c_total_all["roster_valid_matches"], c_total_all["hits"], c_total_all["kills"], c_total_all["missing_count"]), (3, 2, 2, 1, 1))
            self.assertAlmostEqual(c_total_all["damage"], 55.0)

            c_training = combat[(ref.snapshot_id, "steam", None, "steam", "Range_Main", "training", "*", None)]
            self.assertEqual((c_training["match_count"], c_training["roster_valid_matches"], c_training["missing_count"]), (1, 0, 1))
            for col in ("hits", "kills", "damage", "damage_per_hit", "hits_per_minute"):
                self.assertIsNone(c_training[col])

            self.assertEqual(gold_rows["tournament_statistics"], [])
            avail = res.manifest["availability"]
            for name in ("episodes", "first_hit_distance", "third_party"):
                self.assertEqual(avail[name], {"status": "unavailable", "reason": "rule_not_run"})
            self.assertEqual(avail["tournament_statistics"], {"status": "unavailable", "reason": "no_verified_tournament_link"})

    def test_ac3_cr007_02_direct_gold_reconciliation_rejects_per_table_tampering(self):
        # 1. Representative end-to-end staging tamper BEFORE publication blocks publishing
        real_write_table = spark_batch.write_table
        with tempfile.TemporaryDirectory() as tmp:
            out_tamper = Path(tmp) / "out_tamper"

            def tamper_team(frame, path, codec, partitioned=False):
                if Path(path).name == "team_statistics":
                    frame = frame.withColumn("damage", F.col("damage") + F.lit(1.0))
                return real_write_table(frame, path, codec, partitioned=partitioned)

            with mock.patch.object(spark_batch, "write_table", side_effect=tamper_team):
                with self.assertRaisesRegex(BatchError, r"team_statistics differs from Silver.*damage"):
                    run_batch(self.spark, self._rec_data, self._rec_ref.path, out_tamper, partitions=1)
            self.assertEqual(list(out_tamper.iterdir()), [])
            self._assert_no_staging(out_tamper)

        # 2. Targeted per-table grain/column/row checks via _check_table on shared views
        session = self._rec_session
        gold_frames = self._rec_gold
        p1_key = player_key("steam", "account.rec_s1")
        tamper_cases = [
            ("player_statistics", gold_frames["player_statistics"].withColumn("match_count", F.col("match_count") + F.lit(1)), "match_count"),
            ("player_statistics", gold_frames["player_statistics"].where(F.col("player_key") != p1_key), "missing row"),
            ("player_statistics", gold_frames["player_statistics"].union(gold_frames["player_statistics"].limit(1).withColumn("player_key", F.lit("fake_pk"))), "extra row"),
            ("team_statistics", gold_frames["team_statistics"].withColumn("kills", F.col("kills") + F.lit(1)), "kills"),
            ("team_statistics", gold_frames["team_statistics"].withColumn("match_count", F.col("match_count") + F.lit(1)), "match_count"),
            ("team_statistics", gold_frames["team_statistics"].where(F.col("team_id") != "1"), "missing row"),
            ("team_statistics", gold_frames["team_statistics"].union(gold_frames["team_statistics"].limit(1).withColumn("team_id", F.lit("99"))), "extra row"),
            ("weapon_statistics", gold_frames["weapon_statistics"].withColumn("hit_share", F.when(F.col("hit_share").isNotNull(), F.col("hit_share") * F.lit(0.5)).otherwise(F.col("hit_share"))), "hit_share"),
            ("weapon_statistics", gold_frames["weapon_statistics"].withColumn("known_hits", F.col("known_hits") + F.lit(1)), "known_hits"),
            ("weapon_statistics", gold_frames["weapon_statistics"].where(F.col("distance_bin") != "*"), "missing row"),
            ("combat_statistics", gold_frames["combat_statistics"].withColumn("observed_s", F.col("observed_s") + F.lit(1.0)), "observed_s"),
            ("combat_statistics", gold_frames["combat_statistics"].withColumn("match_count", F.col("match_count") + F.lit(1)), "match_count"),
            ("combat_statistics", gold_frames["combat_statistics"].where(F.col("phase") != "*"), "missing row"),
        ]
        for tbl, tampered_df, pattern in tamper_cases:
            with self.subTest(table=tbl, pattern=pattern):
                orig = gold_frames[tbl]
                tampered_df.createOrReplaceTempView(tbl)
                try:
                    with self.assertRaisesRegex(BatchError, f"{tbl} differs from Silver.*{pattern}"):
                        spark_gold._check_table(session, tbl)
                finally:
                    orig.createOrReplaceTempView(tbl)

        # 3. Tournament reconciliation when a verified tournament link exists in Silver
        t_sess = open_session(self.spark, 2)
        silver_tourn = {t: read_batch_table(t_sess, self._rec_batch.path, t) for t in SCHEMAS}
        silver_tourn["matches"] = silver_tourn["matches"].withColumn(
            "tournament_id",
            F.when(F.col("shard") == "tournament", F.lit("tour-007")).otherwise(F.lit(None).cast("string")),
        )
        persisted_tourn = []
        try:
            for t in list(silver_tourn):
                silver_tourn[t] = silver_tourn[t].persist()
                persisted_tourn.append(silver_tourn[t])
            spark_gold.create_views(t_sess, silver_tourn)
            for t, builder in spark_gold.BUILDERS.items():
                built = spark_gold.shape(builder(t_sess), t).persist()
                persisted_tourn.append(built)
                built.createOrReplaceTempView(t)
                if t == "contributions":
                    spark_gold.create_expanded(t_sess)
            spark_gold.reconcile(t_sess)
            t_facts = t_sess.table("silver_facts").persist()
            persisted_tourn.append(t_facts)
            t_facts.createOrReplaceTempView("silver_facts")

            tourn_df = t_sess.table("tournament_statistics")
            tourn_rows = {
                (r["tournament_id"], r["shard"], r["match_id"], r["phase"], r["team_id"]): (
                    r["kills"], r["damage"], r["rank"], r["match_count"]
                )
                for r in tourn_df.collect()
            }
            self.assertEqual(
                tourn_rows,
                {
                    ("tour-007", "tournament", "m-rec-tourn", "*", "1"): (1, 40.0, 1, 1),
                    ("tour-007", "tournament", "m-rec-tourn", "1", "1"): (1, 40.0, 1, 1),
                    ("tour-007", "tournament", "m-rec-tourn", "*", "2"): (0, 0.0, 2, 1),
                },
            )
            for tampered_df, pattern in (
                (tourn_df.withColumn("damage", F.col("damage") + F.lit(1.0)), "damage"),
                (tourn_df.withColumn("match_count", F.col("match_count") + F.lit(1)), "match_count"),
                (tourn_df.where(F.col("team_id") != "1"), "missing row"),
                (tourn_df.union(tourn_df.limit(1).withColumn("team_id", F.lit("99"))), "extra row"),
            ):
                with self.subTest(tournament_tamper=pattern):
                    tampered_df.createOrReplaceTempView("tournament_statistics")
                    try:
                        with self.assertRaisesRegex(BatchError, f"tournament_statistics differs from Silver.*{pattern}"):
                            spark_gold._check_table(t_sess, "tournament_statistics")
                    finally:
                        tourn_df.createOrReplaceTempView("tournament_statistics")
        finally:
            for frame in persisted_tourn:
                frame.unpersist()

    def test_ac3_cr007_04_survival_sum_reconciliation_and_null_vs_zero(self):
        # Verify exact baseline Decimal rows from cached contributions (no extra Spark read)
        by_metric = defaultdict(dict)
        for r in self._rec_rows["contributions"]:
            if r["match_id"] == "m-rec-steam":
                by_metric[r["metric"]][(r["phase"], r["dimension"])] = (r["n"], r["value"])

        self.assertEqual(
            by_metric["survival"],
            {
                ("*", "[60,300)"): (1, Decimal("120.000000000")),
                ("*", "[0,60)"): (1, Decimal("0.000000000")),
                ("*", "unknown"): (1, None),
            },
        )
        self.assertEqual(
            by_metric["combat_hits"],
            {
                ("1", "eligible"): (4, Decimal("45.000000000")),
                ("1", "excluded"): (1, Decimal("15.000000000")),
            },
        )
        self.assertEqual(
            by_metric["combat_density"],
            {
                ("1", "observed"): (3, Decimal("60.000000000")),
                ("1", "unknown"): (1, None),
            },
        )

        # 1. Representative end-to-end publication blocking: mutate ONLY survival.value (120 -> 121)
        real_write_table = spark_batch.write_table
        with tempfile.TemporaryDirectory() as tmp:
            out_bad = Path(tmp) / "out_surv_120_to_121"

            def tamper_survival(frame, path, codec, partitioned=False):
                if Path(path).name == "contributions":
                    cond = (
                        (F.col("match_id") == "m-rec-steam")
                        & (F.col("metric") == "survival")
                        & (F.col("dimension") == "[60,300)")
                    )
                    frame = frame.withColumn(
                        "value", F.when(cond, F.lit("121").cast("decimal(38,9)")).otherwise(F.col("value"))
                    )
                return real_write_table(frame, path, codec, partitioned=partitioned)

            with mock.patch.object(spark_batch, "write_table", side_effect=tamper_survival):
                with self.assertRaisesRegex(BatchError, r"contributions differs from Silver by match.*survival"):
                    run_batch(self.spark, self._rec_data, self._rec_ref.path, out_bad, partitions=1)
            self.assertEqual(list(out_bad.iterdir()), [])
            self._assert_no_staging(out_bad)

        # 2. Targeted _check_values checks for all value-only mutations (n unchanged)
        session = self._rec_session
        base_contrib = self._rec_gold["contributions"]
        direct_cases = [
            ("survival", "[60,300)", "121"),
            ("survival", "[60,300)", "120.000000001"),
            ("survival", "[60,300)", None),
            ("survival", "[0,60)", None),
            ("survival", "unknown", "0"),
            ("combat_hits", "excluded", "16"),
            ("combat_hits", "excluded", None),
            ("combat_density", "observed", "61"),
            ("combat_density", "unknown", "0"),
        ]
        for metric_name, dim, bad_value in direct_cases:
            with self.subTest(metric=metric_name, dimension=dim, bad_value=bad_value):
                self.assertTrue(
                    any(d == dim for (_ph, d) in by_metric[metric_name]),
                    msg=f"baseline missing {metric_name}/{dim}",
                )
                cond = (
                    (F.col("match_id") == "m-rec-steam")
                    & (F.col("metric") == metric_name)
                    & (F.col("dimension") == dim)
                )
                new_val = (
                    F.lit(bad_value).cast("decimal(38,9)")
                    if bad_value is not None
                    else F.lit(None).cast("decimal(38,9)")
                )
                tampered = base_contrib.withColumn("value", F.when(cond, new_val).otherwise(F.col("value")))
                tampered.createOrReplaceTempView("contributions")
                try:
                    with self.assertRaisesRegex(
                        BatchError, f"contributions differs from Silver by match.*{metric_name}"
                    ):
                        spark_gold._check_values(session)
                finally:
                    base_contrib.createOrReplaceTempView("contributions")

    def test_ac3_cr007_05_non_finite_values_rejected_and_not_published(self):
        snap = self._rec_ref.snapshot_id
        p1_key = player_key("steam", "account.rec_s1")

        # Verify exact baseline finite and null values from cached rows
        teams = _index_by_pk(self._rec_rows["team_statistics"], "team_statistics", GOLD_KEYS["team_statistics"])
        self.assertAlmostEqual(
            teams[(snap, "steam", None, "steam", "Erangel_Main", "squad-fpp", "*", "m-rec-steam", "1")]["damage"],
            20.0,
        )
        weapons = _index_by_pk(self._rec_rows["weapon_statistics"], "weapon_statistics", GOLD_KEYS["weapon_statistics"])
        w_ak = weapons[(snap, "steam", None, "steam", "Erangel_Main", "squad-fpp", "*", "WeapAK47_C", "[0,10)")]
        self.assertAlmostEqual(w_ak["hit_share"], 1.0)
        self.assertAlmostEqual(w_ak["kill_share"], 1.0)
        self.assertAlmostEqual(w_ak["damage"], 20.0)
        self.assertIsNone(
            weapons[(snap, "steam", None, "steam", "Erangel_Main", "squad-fpp", "*", "WeapM24_C", "[50,100)")]["kill_share"]
        )
        self.assertIsNone(
            weapons[(snap, "steam", None, "steam", "Erangel_Main", "squad-fpp", "*", "unknown", "[0,10)")]["hit_share"]
        )
        players = _index_by_pk(self._rec_rows["player_statistics"], "player_statistics", GOLD_KEYS["player_statistics"])
        self.assertAlmostEqual(
            players[(snap, "steam", None, "steam", "Erangel_Main", "squad-fpp", "*", p1_key)]["damage"],
            20.0,
        )
        combat = _index_by_pk(self._rec_rows["combat_statistics"], "combat_statistics", GOLD_KEYS["combat_statistics"])
        c_row = combat[(snap, "steam", None, "steam", "Erangel_Main", "squad-fpp", "*", None)]
        self.assertAlmostEqual(c_row["damage"], 45.0)
        self.assertAlmostEqual(c_row["damage_per_hit"], 11.25)
        self.assertAlmostEqual(c_row["hits_per_minute"], 3.0)

        # 1. Representative end-to-end publication blocking for non-finite value
        real_write_table = spark_batch.write_table
        with tempfile.TemporaryDirectory() as tmp:
            out_bad = Path(tmp) / "out_nan"

            def tamper_nan(frame, path, codec, partitioned=False):
                if Path(path).name == "weapon_statistics":
                    cond = (
                        (F.col("weapon_id") == "WeapAK47_C")
                        & (F.col("distance_bin") == "[0,10)")
                        & (F.col("map") == "Erangel_Main")
                        & (F.col("mode") == "squad-fpp")
                        & (F.col("phase") == "*")
                    )
                    frame = frame.withColumn(
                        "hit_share", F.when(cond, F.lit(float("nan")).cast("double")).otherwise(F.col("hit_share"))
                    )
                return real_write_table(frame, path, codec, partitioned=partitioned)

            with mock.patch.object(spark_batch, "write_table", side_effect=tamper_nan):
                with self.assertRaisesRegex(BatchError, r"weapon_statistics differs from Silver.*hit_share"):
                    run_batch(self.spark, self._rec_data, self._rec_ref.path, out_bad, partitions=1)
            self.assertEqual(list(out_bad.iterdir()), [])
            self._assert_no_staging(out_bad)

        # 2. Targeted _check_table checks for Infinity, -Infinity, NaN across all Gold double columns
        session = self._rec_session
        gold_frames = self._rec_gold
        ak_cond = (
            (F.col("weapon_id") == "WeapAK47_C")
            & (F.col("distance_bin") == "[0,10)")
            & (F.col("map") == "Erangel_Main")
            & (F.col("mode") == "squad-fpp")
            & (F.col("phase") == "*")
        )
        combat_cond = (
            (F.col("map") == "Erangel_Main") & (F.col("mode") == "squad-fpp") & (F.col("phase") == "*")
        )
        direct_targets = [
            ("team_statistics", "damage", (F.col("match_id") == "m-rec-steam") & (F.col("team_id") == "1") & (F.col("phase") == "*")),
            ("weapon_statistics", "hit_share", ak_cond),
            ("weapon_statistics", "kill_share", ak_cond),
            (
                "weapon_statistics",
                "hit_share",
                (F.col("weapon_id") == "unknown")
                & (F.col("distance_bin") == "[0,10)")
                & (F.col("map") == "Erangel_Main")
                & (F.col("mode") == "squad-fpp")
                & (F.col("phase") == "*"),
            ),
            (
                "weapon_statistics",
                "kill_share",
                (F.col("weapon_id") == "WeapM24_C")
                & (F.col("distance_bin") == "[50,100)")
                & (F.col("map") == "Erangel_Main")
                & (F.col("mode") == "squad-fpp")
                & (F.col("phase") == "*"),
            ),
            (
                "player_statistics",
                "damage",
                (F.col("player_key") == p1_key)
                & (F.col("map") == "Erangel_Main")
                & (F.col("mode") == "squad-fpp")
                & (F.col("phase") == "*"),
            ),
            ("weapon_statistics", "damage", ak_cond),
            ("combat_statistics", "damage", combat_cond),
            ("combat_statistics", "damage_per_hit", combat_cond),
            ("combat_statistics", "hits_per_minute", combat_cond),
        ]
        for table, column, cond in direct_targets:
            base_df = gold_frames[table]
            for bad_str in ("Infinity", "-Infinity", "NaN"):
                with self.subTest(table=table, column=column, value=bad_str):
                    tampered = base_df.withColumn(
                        column,
                        F.when(cond, F.lit(float(bad_str)).cast("double")).otherwise(F.col(column)),
                    )
                    tampered.createOrReplaceTempView(table)
                    try:
                        with self.assertRaisesRegex(BatchError, f"{table} differs from Silver.*{column}"):
                            spark_gold._check_table(session, table)
                    finally:
                        base_df.createOrReplaceTempView(table)

        # 3. Direct SQL predicate check: NaN and ±Infinity are refused even on both sides
        diff_sess = open_session(self.spark, 2)
        nan, inf = float("nan"), float("inf")
        diff_cases = [
            (10.0, 10.0, False),
            (10.0, 10.0 + 1e-10, False),
            (10.0, 10.0 + 1e-7, True),
            (None, None, False),
            (None, 0.0, True),
            (0.0, None, True),
        ]
        for bad in (nan, inf, -inf):
            diff_cases.extend([
                (10.0, bad, True),
                (bad, 10.0, True),
                (bad, bad, True),
                (None, bad, True),
                (bad, None, True),
            ])
        diff_sess.createDataFrame(
            [(i, c[0]) for i, c in enumerate(diff_cases)], "id int, x double"
        ).createOrReplaceTempView("w")
        diff_sess.createDataFrame(
            [(i, c[1]) for i, c in enumerate(diff_cases)], "id int, x double"
        ).createOrReplaceTempView("g")
        got_diff = {
            r["id"]: r["bad"]
            for r in diff_sess.sql(
                f"SELECT w.id, {spark_gold._differs('x', 'double')} AS bad FROM w JOIN g ON w.id = g.id"
            ).collect()
        }
        self.assertEqual(got_diff, {i: c[2] for i, c in enumerate(diff_cases)})

    def test_ac3_cr007_07_total_symbol_collision_in_map_and_mode_rejected(self):
        # 1. Targeted check_silver per dimension on shared Silver views
        session = self._rec_session
        orig_matches = self._rec_silver["matches"]
        for col_name, expected_code, other_code in (
            ("map", "map_equals_total_symbol", "mode_equals_total_symbol"),
            ("mode", "mode_equals_total_symbol", "map_equals_total_symbol"),
        ):
            with self.subTest(dimension=col_name):
                orig_matches.withColumn(col_name, F.lit("*")).createOrReplaceTempView("matches")
                try:
                    with self.assertRaises(BatchError) as ctx:
                        spark_gold.check_silver(session)
                    msg = str(ctx.exception)
                    self.assertIn("Silver check failed", msg)
                    self.assertIn(expected_code, msg)
                    self.assertNotIn(other_code, msg)
                finally:
                    orig_matches.createOrReplaceTempView("matches")
        spark_gold.check_silver(session)

        # 2. End-to-end run_batch rejects map="*" and mode="*" before publishing, leaving no staging
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_root = root / "data"
            ref_root = root / "ref"
            out_star = root / "out_star"

            rosters = [
                {"id": "r1", "team_id": 1, "rank": 1, "participants": [{"id": "p1", "account_id": "account.st1", "survival": 60.0}]},
                {"id": "r2", "team_id": 2, "rank": 2, "participants": [{"id": "p2", "account_id": "account.st2", "survival": 60.0}]},
            ]
            tel = [
                {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                _damage_event("2026-12-01T00:00:10Z", _actor(1, "account.st1", (0, 0, 0)), _actor(2, "account.st2", (1000, 0, 0)), damage=10.0),
                {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
            ]
            _write_bronze_pair(
                data_root,
                "steam",
                "m-star-map",
                _make_match_doc("m-star-map", map_name="*", mode="squad-fpp", duration=60, rosters=rosters),
                tel,
            )
            _write_bronze_pair(
                data_root,
                "steam",
                "m-star-mode",
                _make_match_doc("m-star-mode", map_name="Erangel_Main", mode="*", duration=60, rosters=rosters),
                tel,
            )

            ref = normalize_snapshot(data_root, ref_root)
            self.assertEqual(ref.report["normalized_matches"], 2)
            with self.assertRaises(BatchError) as ctx:
                run_batch(self.spark, data_root, ref.path, out_star, partitions=1)
            msg = str(ctx.exception)
            self.assertIn("Silver check failed", msg)
            self.assertIn("map_equals_total_symbol", msg)
            self.assertIn("mode_equals_total_symbol", msg)
            self.assertEqual(list(out_star.iterdir()), [])
            self._assert_no_staging(out_star)

    def test_ac4_storage_comparison_codecs_and_layouts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_root = root / "data"
            ref_root = root / "ref"
            out_root = root / "out"
            measure_root = root / "measure"

            rosters = [
                {"id": "r1", "team_id": 1, "rank": 1, "participants": [{"id": "p1", "account_id": "account.p1", "survival": 60.0}]},
                {"id": "r2", "team_id": 2, "rank": 2, "participants": [{"id": "p2", "account_id": "account.p2", "survival": 60.0}]},
            ]
            specs = [
                ("m-day1", "2026-12-01T00:00:00Z", "Erangel_Main", "squad-fpp", 10.0),
                ("m-day5", "2026-12-05T00:00:00Z", "Desert_Main", "duo-fpp", 20.0),
                ("m-nodate", None, "Erangel_Main", "squad-fpp", 30.0),
            ]
            for mid, created_at, map_name, mode, dmg in specs:
                ts_base = created_at or "2026-12-09T00:00:00Z"
                ts_hit = ts_base.replace("00:00:00Z", "00:00:10Z")
                ts_end = ts_base.replace("00:00:00Z", "00:01:00Z")
                _write_bronze_pair(
                    data_root,
                    "steam",
                    mid,
                    _make_match_doc(mid, created_at=created_at, map_name=map_name, mode=mode, duration=60, rosters=rosters),
                    [
                        {"_T": "LogMatchStart", "_D": ts_base},
                        _damage_event(ts_hit, _actor(1, "account.p1", (0, 0, 0)), _actor(2, "account.p2", (2000, 0, 0)), damage=dmg),
                        {"_T": "LogMatchEnd", "_D": ts_end},
                    ],
                )

            ref = normalize_snapshot(data_root, ref_root)
            batch = run_batch(self.spark, data_root, ref.path, out_root, partitions=2, codec="snappy", layout="month")

            events_dir = batch.path / "silver" / "events" / "part_shard=steam"
            self.assertTrue((events_dir / "part_date=2026-12").is_dir())
            self.assertTrue((events_dir / "part_date=unknown").is_dir())

            report = compare_storage(
                self.spark,
                batch.path,
                measure_root,
                codecs=CODECS,
                layouts=tuple(LAYOUTS),
                repeats=2,
                partitions=1,
                map_name="Erangel_Main",
                mode="squad-fpp",
                dates=("2026-12-01", "2026-12-01"),
            )
            self._assert_no_staging(measure_root)
            print("\nACCEPTANCE_STORAGE " + json.dumps(report, sort_keys=True), flush=True)

            self.assertEqual(report["snapshot_id"], ref.snapshot_id)
            self.assertEqual(report["batch_id"], batch.batch_id)
            self.assertEqual(report["table"], "events")
            self.assertEqual(report["repeats"], 2)
            for key in ("python", "java", "spark", "scala"):
                self.assertTrue(report["versions"].get(key))

            by_variant = {(v["layout"], v["codec"]): v for v in report["variants"]}
            self.assertEqual(
                set(by_variant.keys()),
                {(layout, codec) for layout in LAYOUTS for codec in CODECS},
            )

            for (layout, _codec), variant in by_variant.items():
                self.assertEqual(variant["rows"], 9)
                self.assertGreater(variant["bytes"], 0)
                expected_files = 2 if layout == "month" else 3
                self.assertEqual(variant["files"], expected_files)
                for scan_name, exp_events in (("map_mode", 6), ("dates", 3)):
                    scan = variant["scans"][scan_name]
                    self.assertEqual(scan["events"], exp_events)
                    self.assertGreater(scan["files_read"], 0)
                    self.assertGreater(scan["bytes_read"], 0)
                    self.assertEqual(len(scan["seconds"]), 2)
                    self.assertGreaterEqual(scan["min_s"], 0.0)
                    self.assertLessEqual(scan["min_s"], scan["median_s"])
                    self.assertLessEqual(scan["median_s"], scan["max_s"])
                self.assertEqual(variant["scans"]["dates"]["files_read"], 1)
                self.assertLess(variant["scans"]["dates"]["files_read"], variant["files"])

    def test_ac4_write_failure_staging_not_published_and_cr007_03_stray_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_root = root / "data"
            ref_root = root / "ref"
            out_fail = root / "out_fail"
            out_keep = root / "out_keep"
            out_stray_staging = root / "out_stray_staging"

            rosters = [
                {"id": "r1", "team_id": 1, "rank": 1, "participants": [{"id": "p1", "account_id": "account.p1", "survival": 60.0}]},
                {"id": "r2", "team_id": 2, "rank": 2, "participants": [{"id": "p2", "account_id": "account.p2", "survival": 60.0}]},
            ]
            _write_bronze_pair(
                data_root,
                "steam",
                "m-safe",
                _make_match_doc("m-safe", duration=60, rosters=rosters),
                [
                    {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
                    _damage_event("2026-12-01T00:00:10Z", _actor(1, "account.p1", (0, 0, 0)), _actor(2, "account.p2", (1000, 0, 0)), damage=10.0),
                    {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
                ],
            )
            ref = normalize_snapshot(data_root, ref_root)

            # 1. Mid-batch write failure during Gold write -> nothing published, staging removed
            real_write_table = spark_batch.write_table

            def fail_on_gold(frame, path, codec, partitioned=False):
                if "gold" in Path(path).parts:
                    raise OSError("simulated disk full during gold write")
                return real_write_table(frame, path, codec, partitioned=partitioned)

            with mock.patch.object(spark_batch, "write_table", side_effect=fail_on_gold):
                with self.assertRaises(OSError):
                    run_batch(self.spark, data_root, ref.path, out_fail, partitions=1)
            self.assertEqual(list(out_fail.iterdir()), [])

            # 2. Failure during manifest write does not publish or harm an existing published batch
            existing = run_batch(self.spark, data_root, ref.path, out_keep, partitions=1, codec="snappy", layout="month")
            with mock.patch.object(spark_batch, "write_manifest", side_effect=OSError("simulated fsync error")):
                with self.assertRaises(OSError):
                    run_batch(self.spark, data_root, ref.path, out_keep, partitions=1, codec="zstd", layout="day")
            self.assertEqual([p.name for p in out_keep.iterdir()], [existing.batch_id])
            verify_batch(existing.path)

            # 3. CR-007-03: stray files in Gold or Silver directories rejected before reuse/measure
            listed = existing.manifest["files"]
            for prefix in ("gold/team_statistics/", "silver/events/"):
                parquet_rel = next(name for name in listed if name.startswith(prefix))
                parquet_src = existing.path / parquet_rel
                stray_bin = parquet_src.with_name("extra.bin")
                stray_bin.write_bytes(parquet_src.read_bytes())
                try:
                    with self.assertRaises(BatchError):
                        verify_batch(existing.path)
                    with self.assertRaises(BatchError):
                        compare_storage(self.spark, existing.path, root / "measure_stray", repeats=1)
                    if prefix == "gold/team_statistics/":
                        with self.assertRaises(BatchError):
                            run_batch(self.spark, data_root, ref.path, out_keep, partitions=1, codec="snappy", layout="month")
                finally:
                    stray_bin.unlink()

                for bad_name in ("extra.parquet", "_extra", ".orphan.crc"):
                    stray = parquet_src.with_name(bad_name)
                    stray.write_bytes(parquet_src.read_bytes())
                    try:
                        with self.subTest(prefix=prefix, bad_name=bad_name):
                            with self.assertRaises(BatchError):
                                verify_batch(existing.path)
                    finally:
                        stray.unlink()

            self.assertEqual(verify_batch(existing.path), existing.manifest)
            rerun = run_batch(self.spark, data_root, ref.path, out_keep, partitions=1, codec="snappy", layout="month")
            self.assertTrue(rerun.reused)
            self.assertEqual(rerun.manifest, existing.manifest)
            teams_after = read_batch_table(self.spark, rerun.path, "team_statistics").where("team_id = '1' AND phase = '*'").collect()
            self.assertEqual(len(teams_after), 1)
            self.assertAlmostEqual(teams_after[0]["damage"], 10.0)

            # 4. CR-007-03 in staging: stray extra.bin dropped into staging MUST block publish
            def inject_stray_in_staging(frame, path, codec, partitioned=False):
                real_write_table(frame, path, codec, partitioned=partitioned)
                if Path(path).name == "team_statistics":
                    part = next(Path(path).rglob("*.parquet"))
                    part.with_name("extra.bin").write_bytes(part.read_bytes())

            with mock.patch.object(spark_batch, "write_table", side_effect=inject_stray_in_staging):
                with self.assertRaises(BatchError):
                    run_batch(self.spark, data_root, ref.path, out_stray_staging, partitions=1)
            self.assertEqual(list(out_stray_staging.iterdir()), [])

            # 5. Tampered published Parquet byte or symlink fails verify_batch
            tampered_copy = root / "tampered_copy"
            shutil.copytree(existing.path, tampered_copy)
            parquet_file = next(tampered_copy.rglob("*.parquet"))
            parquet_file.write_bytes(parquet_file.read_bytes() + b"\x00")
            with self.assertRaises(BatchError):
                verify_batch(tampered_copy)

            symlink_copy = root / "symlink_copy"
            shutil.copytree(existing.path, symlink_copy)
            os.symlink(ref.path / "manifest.json", symlink_copy / "escape.parquet")
            with self.assertRaises(BatchError):
                verify_batch(symlink_copy)

            # 6. Bronze modified after reference -> BatchError, no published batch, no staging
            tampered_data = root / "tampered_data"
            shutil.copytree(data_root, tampered_data)
            tel_file = tampered_data / "bronze" / "telemetry" / "steam" / "m-safe.json"
            tel_file.write_bytes(tel_file.read_bytes() + b" ")
            out_tampered = root / "out_tampered"
            with self.assertRaises(BatchError):
                run_batch(self.spark, tampered_data, ref.path, out_tampered, partitions=1)
            self.assertEqual(list(out_tampered.iterdir()), [])

            # 7. Invalid arguments and unsafe output paths raise ValueError
            fake_git = root / "fake_repo"
            (fake_git / ".git").mkdir(parents=True)
            for kwargs in (
                {"codec": "gzip"},
                {"layout": "year"},
                {"partitions": 0},
                {"cut_partitions": 0},
            ):
                with self.assertRaises(ValueError):
                    run_batch(self.spark, data_root, ref.path, root / "bad_arg", **kwargs)
            with self.assertRaises(ValueError):
                run_batch(self.spark, data_root, ref.path, fake_git / "out")
            with self.assertRaises(ValueError):
                run_batch(self.spark, data_root, ref.path, data_root / "bronze" / "out")


if __name__ == "__main__":
    unittest.main()
