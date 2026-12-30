"""Independent acceptance QA suite for TASK-013 (offline synthetic fixtures only)."""

import csv
import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from pipelines.episodes import (
    DETECTOR_VERSION,
    KEYS,
    LABEL_COLUMNS,
    TABLES,
    THIRD_PARTY,
    TIME_BASELINE,
    EpisodeError,
    RuleConfig,
    aggregate,
    detect_match,
    detect_snapshot,
    draw_sample,
    episode_id,
    evaluate,
    load_events,
    load_labels,
    load_matches,
    load_run,
    select,
    timeline,
)
from pipelines.normalize import normalize_match, normalize_snapshot
from pipelines.spark import BatchError, run_batch, verify_batch
from pipelines.spark.episodes import (
    _sources,
    compare_cohorts,
    compare_reference,
    read_episode_table,
    run_episodes,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_TEAMS = (1, 2, 3, 4)
_CANDIDATE = "candidate"
_NEGATIVE = "negative"
_AMBIGUOUS = "ambiguous"


def _ts(seconds):
    whole = int(seconds)
    minutes, secs = divmod(whole, 60)
    hours, minutes = divmod(minutes, 60)
    return f"2026-12-01T{hours:02d}:{minutes:02d}:{secs:02d}Z"


def _actor(team_id, x_m=0, y_m=0, *, account=None, with_loc=True):
    obj = {}
    if team_id is not None:
        obj["teamId"] = team_id
    if account is None and team_id is not None:
        account = f"account.t{team_id}"
    if account is not None:
        obj["accountId"] = account
    if with_loc and x_m is not None and y_m is not None:
        obj["location"] = {"x": x_m * 100, "y": y_m * 100, "z": 0}
    else:
        obj["location"] = None
    return obj


def _hit(
    seconds,
    attacker_team,
    victim_team,
    victim_x_m,
    *,
    victim_y_m=0,
    attacker_x_m=0,
    attacker_y_m=0,
    damage=10,
    category="Damage_Gun",
    weapon="WeapAK47_C",
    attacker_account=None,
    victim_account=None,
    victim_loc=True,
    attacker_obj=...,
    ts=None,
):
    attacker = (
        _actor(attacker_team, attacker_x_m, attacker_y_m, account=attacker_account)
        if attacker_obj is ...
        else attacker_obj
    )
    victim = _actor(
        victim_team,
        victim_x_m,
        victim_y_m,
        account=victim_account,
        with_loc=victim_loc,
    )
    event = {
        "_T": "LogPlayerTakeDamage",
        "_D": _ts(seconds) if ts is None else ts,
        "attacker": attacker,
        "victim": victim,
        "damage": damage,
        "damageTypeCategory": category,
    }
    if weapon is not None:
        event["damageCauserName"] = weapon
    return event


def _event(event_type, seconds, **fields):
    return {"_T": event_type, "_D": _ts(seconds), **fields}


def _end(seconds=90):
    return _event("LogMatchEnd", seconds)


def _prefix():
    return [_hit(0, 1, 2, 0), _hit(4, 2, 1, 30)]


def _match_doc(
    match_id,
    *,
    shard="steam",
    map_name="Example",
    mode="squad",
    teams=_TEAMS,
    rosters=True,
    duration=90,
):
    included = []
    if rosters:
        for team_id in teams:
            members = [(f"p{team_id}", f"account.t{team_id}")]
            if team_id == 1:
                members.append(("p1b", "account.t1b"))
            refs = []
            for pid, account in members:
                refs.append({"type": "participant", "id": pid})
                included.append(
                    {
                        "type": "participant",
                        "id": pid,
                        "attributes": {
                            "stats": {"playerId": account, "timeSurvived": float(duration)}
                        },
                    }
                )
            included.append(
                {
                    "type": "roster",
                    "id": f"r{team_id}",
                    "attributes": {"stats": {"teamId": team_id, "rank": team_id}},
                    "relationships": {"participants": {"data": refs}},
                }
            )
    return {
        "data": {
            "type": "match",
            "id": match_id,
            "attributes": {
                "shardId": shard,
                "mapName": map_name,
                "gameMode": mode,
                "matchType": "official",
                "duration": duration,
                "createdAt": "2026-12-01T00:00:00Z",
            },
        },
        "included": included,
    }


def _write_bronze_pair(data_root, shard, match_id, match_doc, telemetry_doc):
    root = Path(data_root)
    match_raw = json.dumps(match_doc, separators=(",", ":")).encode("utf-8")
    tel_raw = json.dumps(telemetry_doc, separators=(",", ":")).encode("utf-8")
    manifest = {
        "schema_version": 1,
        "shard": shard,
        "match_id": match_id,
        "fetched_at": "2026-12-01T00:05:00Z",
        "match_bytes": len(match_raw),
        "telemetry_bytes": len(tel_raw),
        "match_sha256": hashlib.sha256(match_raw).hexdigest(),
        "telemetry_sha256": hashlib.sha256(tel_raw).hexdigest(),
        "telemetry_verification": "asset_link",
        "status": "complete",
    }
    manifest_raw = (json.dumps(manifest, separators=(",", ":")) + "\n").encode("utf-8")
    for kind, payload in (
        ("matches", match_raw),
        ("telemetry", tel_raw),
        ("manifests", manifest_raw),
    ):
        path = root / "bronze" / kind / shard / f"{match_id}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)


def _detect_inline(
    events,
    *,
    config=RuleConfig(),
    shard="steam",
    match_id="m-inline",
    map_name="Example",
    mode="squad",
    teams=_TEAMS,
    rosters=True,
):
    doc = _match_doc(
        match_id,
        shard=shard,
        map_name=map_name,
        mode=mode,
        teams=teams,
        rosters=rosters,
    )
    res = normalize_match(
        json.dumps(doc).encode("utf-8"),
        json.dumps(events).encode("utf-8"),
        shard=shard,
        match_id=match_id,
        snapshot_id="snap-inline",
    )
    return detect_match(res.tables["matches"][0], res.tables["events"], config)


def _pair_rows(rows, version=THIRD_PARTY, pair=("1", "2")):
    return [
        row
        for row in rows
        if row["rule_version"] == version
        and (row["team_low"], row["team_high"]) == pair
    ]


def _outcome(row):
    return (
        row["label"],
        row["reason"],
        row["entrant_team"],
        row["distance_m"],
        row["evidence_indices"],
    )


def _row_equal(left, right):
    if left.keys() != right.keys():
        return False
    for key in left:
        a, b = left[key], right[key]
        if isinstance(a, float) and isinstance(b, float):
            if math.isnan(a) or math.isnan(b) or not math.isclose(
                a, b, rel_tol=1e-12, abs_tol=1e-12
            ):
                return False
        elif a != b:
            return False
    return True


def _s01_to_s15_oracle():
    """Expected outcomes derived solely from docs/testing/fixtures.md & semantic-events.md."""
    p = _prefix()
    quiet = (_NEGATIVE, "NO_ENTRY", None, None, [0, 1])
    return {
        "S01": (
            p + [_hit(12, 3, 2, 90), _end()],
            [(_CANDIDATE, "NEAR_ENTRY", "3", 60.0, [0, 1, 2])],
            [(_CANDIDATE, "TIME_ENTRY", "3", 60.0, [0, 1, 2])],
        ),
        "S02": (
            p + [_event("LogPlayerPosition", 8, character=_actor(3, 30)), _end()],
            [quiet],
            [quiet],
        ),
        "S03": (
            p + [_hit(20, 3, 1, 30), _end()],
            [quiet],
            [quiet],
        ),
        "S04": (
            p + [_hit(19, 3, 1, 130), _end()],
            [(_CANDIDATE, "NEAR_ENTRY", "3", 100.0, [0, 1, 2])],
            [(_CANDIDATE, "TIME_ENTRY", "3", 100.0, [0, 1, 2])],
        ),
        "S05": (
            p + [_hit(12, 3, 1, 131), _end()],
            [(_NEGATIVE, "DISTANT_ONLY", "3", 101.0, [0, 1, 2])],
            [(_CANDIDATE, "TIME_ENTRY", "3", 101.0, [0, 1, 2])],
        ),
        "S06": (
            [_hit(0, 1, 2, 0), _hit(2, 3, 1, 10), _hit(4, 2, 1, 30), _end()],
            [(_AMBIGUOUS, "EARLY_OR_TIED", "3", None, [0, 2, 1])],
            [(_AMBIGUOUS, "EARLY_OR_TIED", "3", None, [0, 2, 1])],
        ),
        "S07": (
            p + [_hit(4, 3, 1, 0), _end()],
            [(_AMBIGUOUS, "EARLY_OR_TIED", "3", None, [0, 1, 2])],
            [(_AMBIGUOUS, "EARLY_OR_TIED", "3", None, [0, 1, 2])],
        ),
        "S08": (
            p + [_hit(9, 3, 1, None, victim_loc=False), _end()],
            [(_AMBIGUOUS, "MISSING_LOCATION", "3", None, [0, 1, 2])],
            [(_CANDIDATE, "TIME_ENTRY", "3", None, [0, 1, 2])],
        ),
        "S09": (
            p + [_hit(8, 3, 1, 50), _hit(9, 4, 1, 40), _end()],
            [(_CANDIDATE, "NEAR_ENTRY", "3", 20.0, [0, 1, 2])],
            [(_CANDIDATE, "TIME_ENTRY", "3", 20.0, [0, 1, 2])],
        ),
        "S10": (
            p + [_event("LogPlayerPosition", 6, character=_actor(3, 10))],
            [(_AMBIGUOUS, "TRUNCATED", None, None, [0, 1])],
            [(_AMBIGUOUS, "TRUNCATED", None, None, [0, 1])],
        ),
        "S11": (
            p + [_hit(19, 1, 2, 5), _hit(35, 2, 1, 7), _end()],
            [quiet, (_NEGATIVE, "NO_ENTRY", None, None, [3])],
            [quiet, (_NEGATIVE, "NO_ENTRY", None, None, [3])],
        ),
        "S12": (
            p
            + [
                _hit(6, 1, 1, 30, attacker_account="account.t1b"),
                _hit(8, None, 1, 30, category="Damage_BlueZone", weapon=None, attacker_obj=None),
                _end(),
            ],
            [quiet],
            [quiet],
        ),
        "S13": (
            p + [_hit(10, 1, 3, 30), _end()],
            [quiet],
            [quiet],
        ),
        "S14": (
            [_hit(12, 3, 2, 90), *p, _end()],
            [(_CANDIDATE, "NEAR_ENTRY", "3", 60.0, [1, 2, 0])],
            [(_CANDIDATE, "TIME_ENTRY", "3", 60.0, [1, 2, 0])],
        ),
        "S15": (
            p + [_hit(6, 3, 1, None, victim_loc=False), _hit(8, 4, 1, 32), _end()],
            [(_CANDIDATE, "NEAR_ENTRY", "4", 2.0, [0, 1, 3])],
            [(_CANDIDATE, "TIME_ENTRY", "3", None, [0, 1, 2])],
        ),
    }


class TestTask013RulesAndCounters(unittest.TestCase):
    """AC1, Q7 S01-S15, F013 ties, CR-013-01 and independent counterexamples."""

    def test_ac1_q7_s01_to_s15_and_baseline(self):
        oracle = _s01_to_s15_oracle()
        for name, (events, want_v01, want_base) in oracle.items():
            with self.subTest(name):
                rows, _ = _detect_inline(events, match_id=name)
                v01_rows = _pair_rows(rows, THIRD_PARTY)
                base_rows = _pair_rows(rows, TIME_BASELINE)
                self.assertEqual([_outcome(r) for r in v01_rows], want_v01)
                self.assertEqual([_outcome(r) for r in base_rows], want_base)
                self.assertEqual(
                    [(r["episode_id"], r["start_index"], r["start_at"], r["last_pair_at"], r["phase_at_start"]) for r in v01_rows],
                    [(r["episode_id"], r["start_index"], r["start_at"], r["last_pair_at"], r["phase_at_start"]) for r in base_rows],
                )
        # S13 reversed damage A->C opens separate episode for (1, 3)
        s13_rows, _ = _detect_inline(oracle["S13"][0], match_id="S13")
        self.assertEqual(
            [_outcome(r) for r in _pair_rows(s13_rows, THIRD_PARTY, pair=("1", "3"))],
            [(_NEGATIVE, "NO_ENTRY", None, None, [2])],
        )
        print(
            f"EVIDENCE_AC1_F013 scenarios={len(oracle)} s05_diverges=true s09_single_row=true",
            flush=True,
        )

    def test_ac1_f013_ties_and_same_team_across_matches(self):
        p = _prefix()
        tie_cases = [
            ("TIE_CD", p + [_hit(12, 3, 2, 90), _hit(12, 4, 1, 40), _end()], "3", 60.0, [0, 1, 2]),
            ("TIE_DC", p + [_hit(12, 4, 1, 40), _hit(12, 3, 2, 90), _end()], "4", 10.0, [0, 1, 2]),
        ]
        for name, events, entrant, dist, ev in tie_cases:
            with self.subTest(name):
                rows, _ = _detect_inline(events, match_id=name)
                self.assertEqual(
                    [_outcome(r) for r in _pair_rows(rows, THIRD_PARTY)],
                    [(_CANDIDATE, "NEAR_ENTRY", entrant, dist, ev)],
                )
                self.assertEqual(
                    [_outcome(r) for r in _pair_rows(rows, TIME_BASELINE)],
                    [(_CANDIDATE, "TIME_ENTRY", entrant, dist, ev)],
                )

        # Counterexample: same timestamp, smaller index is distant, larger index is near.
        # v0.1 must pick valid near candidate (idx 3, team 4); baseline picks smaller index (idx 2, team 3).
        mixed_tie = p + [_hit(12, 3, 1, 200), _hit(12, 4, 1, 40), _end()]
        rows, _ = _detect_inline(mixed_tie, match_id="TIE_MIXED")
        self.assertEqual(
            [_outcome(r) for r in _pair_rows(rows, THIRD_PARTY)],
            [(_CANDIDATE, "NEAR_ENTRY", "4", 10.0, [0, 1, 3])],
        )
        self.assertEqual(
            [_outcome(r) for r in _pair_rows(rows, TIME_BASELINE)],
            [(_CANDIDATE, "TIME_ENTRY", "3", 170.0, [0, 1, 2])],
        )

        # Same team IDs (1, 2, 3) across different matches and shards produce distinct episode IDs.
        r_m1, _ = _detect_inline(_prefix() + [_end()], shard="steam", match_id="m-dup-1")
        r_m2, _ = _detect_inline(_prefix() + [_end()], shard="steam", match_id="m-dup-2")
        r_t1, _ = _detect_inline(_prefix() + [_end()], shard="tournament", match_id="m-dup-1")
        ids = {
            _pair_rows(r)[0]["episode_id"] for r in (r_m1, r_m2, r_t1)
        }
        self.assertEqual(len(ids), 3)
        self.assertEqual(
            _pair_rows(r_m1)[0]["episode_id"],
            episode_id("steam", "m-dup-1", "1", "2", 0),
        )

    def test_ac1_cr013_01_truncated_precedes_other_ambiguous(self):
        # CR-013-01 minimal reproducer: 0 AB 0, 2 CA 10, 4 BA 30 without LogMatchEnd.
        early_cut = [_hit(0, 1, 2, 0), _hit(2, 3, 1, 10), _hit(4, 2, 1, 30)]
        missing_loc_cut = _prefix() + [_hit(9, 3, 1, None, victim_loc=False)]
        distant_cut = _prefix() + [_hit(12, 3, 1, 131)]
        candidate_cut = _prefix() + [_hit(12, 3, 2, 90)]
        early_ended = early_cut + [_end(6)]
        window_reached = _prefix() + [_event("LogPlayerPosition", 19, character=_actor(3, 10))]

        cases = [
            ("early_cut_v01", early_cut, THIRD_PARTY, (_AMBIGUOUS, "TRUNCATED", None, None, [0, 2])),
            ("early_cut_base", early_cut, TIME_BASELINE, (_AMBIGUOUS, "TRUNCATED", None, None, [0, 2])),
            ("missing_loc_cut_v01", missing_loc_cut, THIRD_PARTY, (_AMBIGUOUS, "TRUNCATED", None, None, [0, 1])),
            ("missing_loc_cut_base", missing_loc_cut, TIME_BASELINE, (_CANDIDATE, "TIME_ENTRY", "3", None, [0, 1, 2])),
            ("distant_cut_v01", distant_cut, THIRD_PARTY, (_AMBIGUOUS, "TRUNCATED", None, None, [0, 1])),
            ("distant_cut_base", distant_cut, TIME_BASELINE, (_CANDIDATE, "TIME_ENTRY", "3", 101.0, [0, 1, 2])),
            ("candidate_cut_v01", candidate_cut, THIRD_PARTY, (_CANDIDATE, "NEAR_ENTRY", "3", 60.0, [0, 1, 2])),
            ("candidate_cut_base", candidate_cut, TIME_BASELINE, (_CANDIDATE, "TIME_ENTRY", "3", 60.0, [0, 1, 2])),
            ("early_ended_v01", early_ended, THIRD_PARTY, (_AMBIGUOUS, "EARLY_OR_TIED", "3", None, [0, 2, 1])),
            ("early_ended_base", early_ended, TIME_BASELINE, (_AMBIGUOUS, "EARLY_OR_TIED", "3", None, [0, 2, 1])),
            ("window_reached_v01", window_reached, THIRD_PARTY, (_NEGATIVE, "NO_ENTRY", None, None, [0, 1])),
        ]
        for label, events, version, expected in cases:
            with self.subTest(label):
                rows, _ = _detect_inline(events, match_id=label)
                self.assertEqual([_outcome(r) for r in _pair_rows(rows, version)], [expected])
        print(
            f"EVIDENCE_CR013_01 cases={len(cases)} detector_version={DETECTOR_VERSION}",
            flush=True,
        )

    def test_ac1_independent_counterexamples_and_boundaries(self):
        # 1. Exact 2D Euclidean distance (60, 80) -> 100.0m NEAR_ENTRY; (60, 80.1) -> DISTANT_ONLY.
        #    Sniper attacker at x=800m does NOT trigger distant because distance is victim-to-victim.
        p = _prefix()
        exact_2d, _ = _detect_inline(
            p + [_hit(10, 3, 1, 90, victim_y_m=80, attacker_x_m=800), _end()]
        )
        self.assertEqual(
            [_outcome(r) for r in _pair_rows(exact_2d)],
            [(_CANDIDATE, "NEAR_ENTRY", "3", 100.0, [0, 1, 2])],
        )
        over_2d, _ = _detect_inline(
            p + [_hit(10, 3, 1, 90, victim_y_m=80.1, attacker_x_m=30), _end()]
        )
        self.assertEqual(_pair_rows(over_2d)[0]["reason"], "DISTANT_ONLY")

        # 2. Outside hit C->A does NOT extend the A-B episode window (window ends at 4+15=19).
        no_extend, _ = _detect_inline(
            p + [_hit(12, 3, 1, 200), _hit(20, 3, 1, 30), _end()]
        )
        self.assertEqual(
            [_outcome(r) for r in _pair_rows(no_extend)],
            [(_NEGATIVE, "DISTANT_ONLY", "3", 170.0, [0, 1, 2])],
        )

        # 3. LogPlayerAttack and zero-damage hits never establish a reply.
        fake_reply, _ = _detect_inline(
            [
                _hit(0, 1, 2, 0),
                _event("LogPlayerAttack", 2, attacker=_actor(2, 0)),
                _hit(3, 2, 1, 30, damage=0),
                _hit(6, 3, 1, 30),
                _end(),
            ]
        )
        self.assertEqual(
            [_outcome(r) for r in _pair_rows(fake_reply)],
            [(_AMBIGUOUS, "EARLY_OR_TIED", "3", None, [0, 3])],
        )

        # 4. Exact fractional-second boundary (> 15s splits episode and falls outside window).
        frac_ts = "2026-12-01T00:00:19.00000000000000000001Z"
        split_rows, _ = _detect_inline(p + [_hit(19, 1, 2, 0, ts=frac_ts), _end()])
        self.assertEqual(len(_pair_rows(split_rows)), 2)
        out_rows, _ = _detect_inline(p + [_hit(19, 3, 1, 30, ts=frac_ts), _end()])
        self.assertEqual(_pair_rows(out_rows)[0]["reason"], "NO_ENTRY")

        # 5. Nearest pair hit must be strictly before the outside hit (never a later pair hit).
        nearest_rows, _ = _detect_inline(
            p + [_hit(9, 3, 1, 200), _hit(10, 1, 2, 200), _end()]
        )
        self.assertEqual(
            [_outcome(r) for r in _pair_rows(nearest_rows)],
            [(_NEGATIVE, "DISTANT_ONLY", "3", 170.0, [0, 1, 2])],
        )

        # 6. Numeric team ordering ("2" < "10") and phase_at_start frozen at opening hit.
        phase_events = [
            _event("LogPhaseChange", 1, phase=2),
            _hit(2, 10, 2, 0),
            _event("LogPhaseChange", 3, phase=3),
            _hit(4, 2, 10, 0),
            _end(),
        ]
        phase_rows, _ = _detect_inline(phase_events, mode="squad-fpp", teams=(2, 10, 3))
        row = _pair_rows(phase_rows, pair=("2", "10"))[0]
        self.assertEqual((row["phase_at_start"], row["start_index"]), ("2", 1))

        # 7. Damage exclusion counts reconcile; non-squad & invalid-roster matches excluded.
        mixed_dmg = (
            _prefix()
            + [
                _hit(5, 1, 1, 30, attacker_account="account.t1b"),
                _hit(6, 1, 1, 30),  # self_damage (same account)
                _hit(7, None, 1, 30, category="Damage_BlueZone", weapon=None, attacker_obj=None),
                _hit(8, 1, 2, 30, damage=0),
                _hit(9, 1, 99, 30),
                _end(),
            ]
        )
        _, counts = _detect_inline(mixed_dmg)
        self.assertEqual(
            dict(counts),
            {
                "matches": 1,
                "matches_eligible": 1,
                "damage_rows": 7,
                "combat_hits": 2,
                "damage_excluded:same_team": 1,
                "damage_excluded:self_damage": 1,
                "damage_excluded:environment": 1,
                "damage_excluded:zero_damage": 1,
                "damage_excluded:team_unknown": 1,
            },
        )
        duo_rows, duo_counts = _detect_inline(_prefix() + [_end()], mode="duo")
        self.assertEqual(duo_rows, [])
        self.assertEqual(duo_counts["match_excluded:mode_not_squad"], 1)
        self.assertEqual(duo_counts["damage_excluded:match_excluded"], 2)

        bad_roster_rows, bad_roster_counts = _detect_inline(
            _prefix() + [_end()], rosters=False
        )
        self.assertEqual(bad_roster_rows, [])
        self.assertEqual(bad_roster_counts["match_excluded:roster_invalid"], 1)

        # 8. Dev-only RuleConfig versioning and validation.
        dev_cfg = RuleConfig(gap_s=10, distance_m=150)
        dev_rows, _ = _detect_inline(_s01_to_s15_oracle()["S05"][0], config=dev_cfg)
        self.assertEqual(
            {(r["rule_version"], r["reason"]) for r in dev_rows if (r["team_low"], r["team_high"]) == ("1", "2")},
            {
                (THIRD_PARTY + "-gap10-dist150", "NEAR_ENTRY"),
                (TIME_BASELINE + "-gap10", "TIME_ENTRY"),
            },
        )
        for bad in (0, -5, 1.5, True):
            with self.assertRaises(ValueError):
                RuleConfig(gap_s=bad)
            with self.assertRaises(ValueError):
                RuleConfig(distance_m=bad)

        # 9. Cross-match events and duplicate event_index refused.
        doc = _match_doc("m-guard")
        norm = normalize_match(
            json.dumps(doc).encode("utf-8"),
            json.dumps(_prefix()).encode("utf-8"),
            shard="steam",
            match_id="m-guard",
            snapshot_id="snap-guard",
        )
        with self.assertRaises(ValueError):
            detect_match({**norm.tables["matches"][0], "shard": "tournament"}, norm.tables["events"])
        with self.assertRaises(ValueError):
            detect_match(norm.tables["matches"][0], norm.tables["events"] * 2)


class TestTask013PipelineSparkAndCLI(unittest.TestCase):
    """AC2, AC4 cohorts, CR-013-02 and CLI integration on one shared Spark session."""

    @classmethod
    def setUpClass(cls):
        cls._spark_tmp = tempfile.TemporaryDirectory(prefix="wwdm-t013-spark-")
        cls._work_tmp = tempfile.TemporaryDirectory(prefix="wwdm-t013-work-")
        spark_base = Path(cls._spark_tmp.name)
        warehouse = spark_base / "warehouse"
        local_dir = spark_base / "local"
        warehouse.mkdir()
        local_dir.mkdir()
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("wwdm-task013-acceptance")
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
            cls.root = Path(cls._work_tmp.name)
            cls.data_root = cls.root / "data"
            cls._build_fixture(cls.data_root)
            cls.snapshot = normalize_snapshot(cls.data_root, cls.root / "silver").path
            cls.matches = load_matches(cls.snapshot)
            cls.ref_out = cls.root / "ref_runs"
            cls.ref_run = detect_snapshot(cls.snapshot, cls.ref_out)
            cls.batch = run_batch(
                cls.spark, cls.data_root, cls.snapshot, cls.root / "batches",
                partitions=2, cut_partitions=3,
            )
            cls.ep_out = cls.root / "spark_episodes"
            cls.ep_batch = run_episodes(
                cls.spark, cls.batch.path, cls.ep_out, partitions=2, codec="snappy"
            )
            cls.zstd_out = cls.root / "spark_episodes_zstd"
            cls.zstd_batch = run_episodes(
                cls.spark, cls.batch.path, cls.zstd_out, partitions=2, codec="zstd"
            )
            cls.spark_episodes_rows = [
                r.asDict(recursive=True)
                for r in read_episode_table(cls.spark, cls.ep_batch.path, "episodes").collect()
            ]
            cls.spark_stats_rows = [
                r.asDict(recursive=True)
                for r in read_episode_table(cls.spark, cls.ep_batch.path, "episode_statistics").collect()
            ]
            cls.cohorts = compare_cohorts(cls.spark, cls.batch.path, cls.ep_batch.path)
        except Exception:
            cls.tearDownClass()
            raise

    @classmethod
    def _build_fixture(cls, data_root):
        oracle = _s01_to_s15_oracle()
        for name, (events, _, _) in oracle.items():
            if name == "S01":
                # Keep raw indices 0, 1, 2 for hits; place LogMatchStart at index 4.
                s01_events = events + [_event("LogMatchStart", 0)]
                _write_bronze_pair(
                    data_root,
                    "tournament",
                    "S01",
                    _match_doc("S01", shard="tournament", map_name="Example", mode="squad"),
                    s01_events,
                )
                _write_bronze_pair(
                    data_root,
                    "steam",
                    "S01",
                    _match_doc("S01", shard="steam", map_name="Example", mode="squad"),
                    s01_events,
                )
                continue
            map_name = (
                "Savage_Main" if name == "S05"
                else "Desert_Main" if name == "S10"
                else "Example"
            )
            _write_bronze_pair(
                data_root,
                "steam",
                name,
                _match_doc(name, shard="steam", map_name=map_name, mode="squad"),
                events,
            )

        p = _prefix()
        _write_bronze_pair(
            data_root, "steam", "TIE1", _match_doc("TIE1"),
            p + [_hit(12, 3, 2, 90), _hit(12, 4, 1, 40), _end()],
        )
        _write_bronze_pair(
            data_root, "steam", "TIE2", _match_doc("TIE2"),
            p + [_hit(12, 4, 1, 40), _hit(12, 3, 2, 90), _end()],
        )

        # Multi-phase squad-fpp match on Erangel_Main for phase density & distance bins.
        phase_events = [
            _event("LogMatchStart", 0),
            _event("LogPhaseChange", 0, phase=1),
            _hit(0, 1, 2, 0, damage=10, attacker_x_m=0),
            _hit(4, 2, 1, 30, damage=20, attacker_x_m=0),
            _hit(12, 3, 2, 90, damage=30, attacker_x_m=0),
            _event("LogPhaseChange", 30, phase=2),
            _hit(35, 1, 2, 10, damage=40, attacker_x_m=0),
            _end(90),
        ]
        _write_bronze_pair(
            data_root,
            "steam",
            "M_PHASE",
            _match_doc("M_PHASE", shard="steam", map_name="Erangel_Main", mode="squad-fpp"),
            phase_events,
        )

        # Non-squad, invalid roster, empty telemetry, and corrupt checksum matches.
        _write_bronze_pair(
            data_root, "steam", "M_DUO", _match_doc("M_DUO", mode="duo"), p + [_end()]
        )
        _write_bronze_pair(
            data_root, "steam", "M_BAD_ROSTER",
            _match_doc("M_BAD_ROSTER", mode="squad", rosters=False), p + [_end()],
        )
        _write_bronze_pair(
            data_root, "steam", "M_EMPTY", _match_doc("M_EMPTY", mode="squad"), []
        )
        _write_bronze_pair(
            data_root, "steam", "M_CORRUPT", _match_doc("M_CORRUPT", mode="squad"), p + [_end()]
        )
        corrupt_tel = data_root / "bronze" / "telemetry" / "steam" / "M_CORRUPT.json"
        corrupt_tel.write_bytes(corrupt_tel.read_bytes().replace(b"10", b"11", 1))

    @classmethod
    def tearDownClass(cls):
        try:
            if getattr(cls, "spark", None) is not None:
                cls.spark.stop()
        finally:
            cls._work_tmp.cleanup()
            cls._spark_tmp.cleanup()

    def _run_cli(self, *args):
        proc = subprocess.run(
            [sys.executable, "-m", "pipelines.episodes", *args],
            cwd=str(_REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        rows = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
        return proc.returncode, rows, proc.stderr

    def test_ac2_reference_rerun_spark_parity_and_storage(self):
        # 1. Reference rerun is idempotent and reuses existing publication.
        again_ref = detect_snapshot(self.snapshot, self.ref_out)
        self.assertTrue(again_ref.reused)
        self.assertEqual(again_ref.run_id, self.ref_run.run_id)
        self.assertEqual(again_ref.episodes, self.ref_run.episodes)
        self.assertEqual(again_ref.statistics, self.ref_run.statistics)
        self.assertEqual(load_run(self.ref_run.path).episodes, self.ref_run.episodes)
        self.assertEqual(os.listdir(self.ref_out), [self.ref_run.run_id])

        # 2. Same match_id ("S01") across steam & tournament stays isolated.
        s01_rows = [
            r for r in _pair_rows(self.ref_run.episodes, THIRD_PARTY)
            if r["match_id"] == "S01"
        ]
        self.assertEqual({r["shard"] for r in s01_rows}, {"steam", "tournament"})
        self.assertEqual(len({r["episode_id"] for r in s01_rows}), 2)

        # 3. Manifest counts reconcile across eligible, excluded and failed matches.
        counts = self.ref_run.manifest["counts"]
        self.assertEqual(counts["matches"], 22)
        self.assertEqual(counts["matches_eligible"], 20)
        self.assertEqual(counts["match_excluded:mode_not_squad"], 1)
        self.assertEqual(counts["match_excluded:roster_invalid"], 1)
        self.assertEqual(counts["matches_failed"], 1)
        self.assertEqual(
            counts["damage_rows"],
            counts["combat_hits"]
            + sum(n for k, n in counts.items() if k.startswith("damage_excluded:")),
        )

        # 4. Spark parity vs reference (compare_reference + field-by-field collected rows).
        parity = compare_reference(self.spark, self.ep_batch.path, self.ref_run)
        self.assertTrue(parity["equal"], parity)
        self.assertTrue(parity["counts_equal"], parity)
        for table in ("episodes", "episode_statistics"):
            part = parity["tables"][table]
            self.assertEqual((part["missing"], part["extra"], part["changed"]), (0, 0, 0))

        for table, ref_rows, spark_rows in (
            ("episodes", self.ref_run.episodes, self.spark_episodes_rows),
            ("episode_statistics", self.ref_run.statistics, self.spark_stats_rows),
        ):
            pk = KEYS[table]
            ref_map = {tuple(r[k] for k in pk): r for r in ref_rows}
            spark_map = {tuple(r[k] for k in pk): r for r in spark_rows}
            self.assertEqual(set(spark_map), set(ref_map))
            for key, exp in ref_map.items():
                self.assertTrue(_row_equal(spark_map[key], exp), f"{table} {key}")

        # 5. Spark rerun with different partitions reuses batch; source batch stays valid.
        again_spark = run_episodes(
            self.spark, self.batch.path, self.ep_out, partitions=3, codec="snappy"
        )
        self.assertTrue(again_spark.reused)
        self.assertEqual(again_spark.batch_id, self.ep_batch.batch_id)
        self.assertEqual(again_spark.manifest, self.ep_batch.manifest)
        self.assertEqual(verify_batch(self.batch.path), self.batch.manifest)

        # 6. Storage codec parity (zstd vs snappy) and byte measurements.
        self.assertNotEqual(self.zstd_batch.batch_id, self.ep_batch.batch_id)
        zstd_parity = compare_reference(self.spark, self.zstd_batch.path, self.ref_run)
        self.assertTrue(zstd_parity["equal"], zstd_parity)
        self.assertEqual(self.zstd_batch.manifest["tables"], self.ep_batch.manifest["tables"])
        snappy_bytes = sum(f["bytes"] for f in self.ep_batch.manifest["files"].values())
        zstd_bytes = sum(f["bytes"] for f in self.zstd_batch.manifest["files"].values())
        self.assertGreater(snappy_bytes, 0)
        self.assertGreater(zstd_bytes, 0)

        # 7. Negative Spark arguments refused without publishing.
        for bad_kw in ({"partitions": 0}, {"codec": "gzip"}):
            with self.assertRaises(ValueError):
                run_episodes(self.spark, self.batch.path, self.ep_out, **bad_kw)
        with self.assertRaises(ValueError):
            run_episodes(self.spark, self.batch.path, self.batch.path / "nested")
        with self.assertRaises(BatchError):
            compare_cohorts(self.spark, self.batch.path, self.batch.path)

        print(
            f"EVIDENCE_AC2_PARITY equal={parity['equal']} episodes={len(self.ref_run.episodes)} "
            f"stats={len(self.ref_run.statistics)} snappy_bytes={snappy_bytes} zstd_bytes={zstd_bytes}",
            flush=True,
        )

    def test_ac2_group_drilldown_timeline_and_cli(self):
        # Gold aggregation: Savage_Main (S05) vs Desert_Main (S10 all-ambiguous -> null rate).
        savage_v01, = [
            r for r in self.ref_run.statistics
            if r["map"] == "Savage_Main" and r["rule_version"] == THIRD_PARTY
        ]
        savage_base, = [
            r for r in self.ref_run.statistics
            if r["map"] == "Savage_Main" and r["rule_version"] == TIME_BASELINE
        ]
        self.assertEqual((savage_v01["episode_count"], savage_v01["candidate_rate"], savage_v01["coverage"]), (2, 0.0, 1.0))
        self.assertEqual((savage_base["episode_count"], savage_base["candidate_rate"], savage_base["coverage"]), (2, 0.5, 1.0))

        desert_v01, = [
            r for r in self.ref_run.statistics
            if r["map"] == "Desert_Main" and r["rule_version"] == THIRD_PARTY
        ]
        self.assertIsNone(desert_v01["candidate_rate"])
        self.assertEqual(desert_v01["coverage"], 0.0)
        with self.assertRaises(ValueError):
            aggregate(self.ref_run.episodes[:1] * 2, self.matches)

        # Drill-down from group to timeline down to raw event_index (S14 out-of-order [1, 2, 0]).
        s14_ep, = select(
            self.ref_run.episodes, self.matches, match_id="S14",
            rule_version=THIRD_PARTY, label=_CANDIDATE,
        )
        s14_events = load_events(self.snapshot, "steam", "S14")
        tl = timeline(s14_ep, s14_events)
        self.assertEqual(
            [(e["event_index"], e["offset_s"], e["role"]) for e in tl["events"]],
            [(1, 0.0, "opening"), (2, 4.0, "evidence"), (0, 12.0, "entrant")],
        )
        blind_text = json.dumps(timeline(s14_ep, s14_events, blind=True))
        for forbidden in ("label", "reason", "rule_version", "role", "entrant", "player_key", "account."):
            self.assertNotIn(forbidden, blind_text)
        with self.assertRaises(ValueError):
            timeline(s14_ep, [e for e in s14_events if e["event_index"] != 0])

        # CLI subprocess checks as a user.
        code, rows, _ = self._run_cli(
            "detect", "--snapshot", str(self.snapshot), "--output", str(self.ref_out)
        )
        self.assertEqual(code, 0)
        self.assertTrue(rows[0]["reused"])
        self.assertEqual(rows[0]["run_id"], self.ref_run.run_id)

        run_arg = ("--snapshot", str(self.snapshot), "--run", str(self.ref_run.path))
        code, grp_rows, _ = self._run_cli("groups", *run_arg, "--map", "Savage_Main")
        self.assertEqual((code, len(grp_rows)), (0, 2))

        code, list_rows, _ = self._run_cli(
            "list", *run_arg, "--match-id", "S14", "--rule", THIRD_PARTY, "--label", _CANDIDATE
        )
        self.assertEqual((code, [r["evidence_indices"] for r in list_rows]), (0, [[1, 2, 0]]))

        ep_id = list_rows[0]["episode_id"]
        code, tl_rows, _ = self._run_cli("timeline", *run_arg, "--episode-id", ep_id)
        self.assertEqual((code, [e["event_index"] for e in tl_rows[0]["events"]]), (0, [1, 2, 0]))

        code, blind_rows, _ = self._run_cli(
            "timeline", *run_arg, "--episode-id", ep_id, "--blind"
        )
        self.assertEqual(code, 0)
        self.assertNotIn("label", blind_rows[0]["episode"])

        code, bad_rows, err = self._run_cli("timeline", *run_arg, "--episode-id", "does-not-exist")
        self.assertEqual((code, bad_rows), (2, []))
        self.assertIn("error:", err)

        # CLI sample -> evaluate (without labels -> NOT RUN; with partial CSV -> MEASURED & CR-013-03).
        code, plan_rows, _ = self._run_cli("sample", *run_arg, "--seed", "13")
        self.assertEqual(code, 0)
        plan = plan_rows[0]
        with tempfile.TemporaryDirectory(prefix="wwdm-t013-cli-") as tmp:
            tmp_dir = Path(tmp)
            plan_path = tmp_dir / "plan.json"
            plan_path.write_text(json.dumps(plan), encoding="utf-8")

            code, eval_empty, _ = self._run_cli("evaluate", *run_arg, "--sample", str(plan_path))
            self.assertEqual((code, eval_empty[0]["status"], eval_empty[0]["decision"]), (0, "NOT RUN", "NOT RUN"))

            holdout_ep = plan["sets"]["holdout"][0]
            ep_meta = next(r for r in self.ref_run.episodes if r["episode_id"] == holdout_ep)
            csv_path = tmp_dir / "labels.csv"
            with open(csv_path, "w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, LABEL_COLUMNS)
                writer.writeheader()
                for rev in ("r1", "r2"):
                    writer.writerow(
                        dict(
                            zip(
                                LABEL_COLUMNS,
                                (ep_meta["shard"], ep_meta["match_id"], holdout_ep, "holdout", rev, "yes", "", "", ""),
                            )
                        )
                    )
            code, eval_cli, _ = self._run_cli(
                "evaluate", *run_arg, "--sample", str(plan_path),
                "--labels", str(csv_path), "--blind-reviewer", "r1", "--blind-reviewer", "r2",
                "--decision", "narrow", "--rationale", "synthetic_cli_check",
            )
            self.assertEqual(code, 0)
            rep = eval_cli[0]
            self.assertEqual((rep["status"], rep["decision"], rep["rationale"]), ("MEASURED", "narrow", "synthetic_cli_check"))
            self.assertEqual((rep["sets"]["holdout"]["labelled"], rep["sets"]["holdout"]["labelled_matches"]), (1, 1))
            self.assertIn("holdout_sample_below_target", rep["limits"])

            # Tampered run file checksum refused with EpisodeError and CLI exit 2.
            tampered_run = tmp_dir / "tampered_run"
            shutil.copytree(self.ref_run.path, tampered_run)
            ep_file = tampered_run / "episodes.jsonl"
            ep_file.write_bytes(ep_file.read_bytes() + b"\n")
            with self.assertRaises(EpisodeError):
                load_run(tampered_run)
            code, _, _ = self._run_cli("groups", "--snapshot", str(self.snapshot), "--run", str(tampered_run))
            self.assertEqual(code, 2)

    def test_ac4_cohorts_and_cr013_02_tournament_vs_public(self):
        # 1. Third-party rate by map (including null rate on Desert_Main & squad-fpp Erangel_Main).
        by_map = {
            (r["shard"], r["map"], r["mode"], r["rule_version"]): r
            for r in self.cohorts["third_party_by_map"]
        }
        self.assertEqual(by_map["steam", "Savage_Main", "squad", THIRD_PARTY]["candidate_rate"], 0.0)
        self.assertEqual(by_map["steam", "Savage_Main", "squad", TIME_BASELINE]["candidate_rate"], 0.5)
        self.assertIsNone(by_map["steam", "Desert_Main", "squad", THIRD_PARTY]["candidate_rate"])
        self.assertEqual(by_map["steam", "Desert_Main", "squad", THIRD_PARTY]["coverage"], 0.0)
        erangel = by_map["steam", "Erangel_Main", "squad-fpp", THIRD_PARTY]
        self.assertEqual((erangel["eligible_match_count"], erangel["episode_count"]), (1, 3))
        self.assertAlmostEqual(erangel["candidate_rate"], 1 / 3)
        # Example/squad has 16 eligible (M_DUO & M_BAD_ROSTER excluded) and 15 with episodes (M_EMPTY has 0).
        example_pub = by_map["steam", "Example", "squad", THIRD_PARTY]
        self.assertEqual((example_pub["eligible_match_count"], example_pub["match_count"]), (16, 15))

        # 2. Hits per minute by phase (tournament S01 and multi-phase Erangel_Main).
        density = {
            (r["shard"], r["map"], r["phase"]): r
            for r in self.cohorts["hits_per_minute_by_phase"]
        }
        t_all = density["tournament", "Example", "*"]
        self.assertEqual((t_all["observed_hits"], t_all["observed_s"], t_all["hits_per_minute"]), (3, 90.0, 2.0))
        p1 = density["steam", "Erangel_Main", "1"]
        p2 = density["steam", "Erangel_Main", "2"]
        p_all = density["steam", "Erangel_Main", "*"]
        self.assertEqual((p1["observed_hits"], p1["observed_s"], p1["hits_per_minute"]), (3, 30.0, 6.0))
        self.assertEqual((p2["observed_hits"], p2["observed_s"], p2["hits_per_minute"]), (1, 60.0, 1.0))
        self.assertEqual((p_all["observed_hits"], p_all["observed_s"]), (4, 90.0))
        self.assertAlmostEqual(p_all["hits_per_minute"], 8.0 / 3.0)

        # 3. Damage by attacker-victim distance bin.
        erangel_dmg = {
            r["dimension"]: (r["match_count"], r["hits"], r["damage_per_hit"])
            for r in self.cohorts["damage_by_distance"]
            if (r["shard"], r["map"]) == ("steam", "Erangel_Main")
        }
        self.assertEqual(
            erangel_dmg,
            {
                "[0,10)": (1, 1, 10.0),
                "[10,25)": (1, 1, 40.0),
                "[25,50)": (1, 1, 20.0),
                "[50,100)": (1, 1, 30.0),
            },
        )

        # 4. Bot cohorts: NOT RUN when Silver has no verified bot signal.
        bots = self.cohorts["bot_cohorts"]
        self.assertEqual((bots["status"], bots["reason"]), ("NOT RUN", "no_verified_bot_signal"))
        self.assertEqual({r["dimension"] for r in bots["hits_by_kind"]}, {"unknown"})
        for limit in ("descriptive_only", "game_version_not_in_silver", "no_verified_bot_signal"):
            self.assertIn(limit, self.cohorts["limits"])

        # 5. CR-013-02 end-to-end: unlinked Silver tournament row MUST return NOT RUN, keeping separate N.
        tvp = self.cohorts["tournament_vs_public"]
        self.assertEqual(
            (tvp["status"], tvp["reason"], tvp["pairs"]),
            ("NOT RUN", "unsupported_no_tournament_link", []),
        )
        cup, = tvp["sources"]["tournament"]
        pub_ex, = [
            r for r in tvp["sources"]["public"]
            if (r["map"], r["mode"]) == ("Example", "squad")
        ]
        self.assertEqual(
            (
                cup["match_count"],
                cup["third_party"][THIRD_PARTY]["eligible_match_count"],
                cup["third_party"][THIRD_PARTY]["episode_count"],
                cup["third_party"][THIRD_PARTY]["candidate_rate"],
            ),
            (1, 1, 2, 0.5),
        )
        self.assertEqual(
            (pub_ex["roster_valid_matches"], pub_ex["third_party"][THIRD_PARTY]["eligible_match_count"]),
            (16, 16),
        )

        # 6. CR-013-02 targeted _sources verification matrix.
        linked = {**cup, "tournament_id": "cup-2026"}
        verified_cup = {**linked, "game_version": "31.1"}
        verified_pub = {**pub_ex, "game_version": "31.1"}
        negative_matrix = [
            ("no_tournament_matches", [pub_ex]),
            ("no_public_matches", [cup]),
            ("no_tournament_matches", [{**cup, "roster_valid_matches": 0}, pub_ex]),
            ("no_common_map_and_mode", [{**cup, "map": "Other_Main"}, pub_ex]),
            ("no_common_map_and_mode", [{**cup, "mode": "squad-fpp"}, pub_ex]),
            ("no_common_map_and_mode", [{**linked, "map": "unknown"}, {**pub_ex, "map": "unknown"}]),
            ("unsupported_no_tournament_link", [cup, pub_ex]),
            ("unsupported_game_version_not_verified", [linked, pub_ex]),
            ("unsupported_game_version_not_verified", [{**linked, "game_version": "unknown"}, {**pub_ex, "game_version": "unknown"}]),
            ("unsupported_game_version_not_verified", [verified_cup, {**pub_ex, "game_version": "31.2"}]),
        ]
        for expected_reason, rows in negative_matrix:
            with self.subTest(expected_reason=expected_reason):
                res = _sources([], rows)
                self.assertEqual((res["status"], res["reason"], res["pairs"]), ("NOT RUN", expected_reason, []))

        measured = _sources([], [verified_cup, verified_pub])
        self.assertEqual((measured["status"], measured["reason"], len(measured["pairs"])), ("MEASURED", None, 1))
        pair = measured["pairs"][0]
        self.assertEqual((pair["map"], pair["mode"], pair["tournament"]["tournament_id"]), ("Example", "squad", "cup-2026"))
        print(
            f"EVIDENCE_AC4_COHORTS tvp_status={tvp['status']} tvp_reason={tvp['reason']} "
            f"sources_matrix={len(negative_matrix) + 1} bot_status={bots['status']}",
            flush=True,
        )


def _pred(ep_id, label, version, *, match_id=None, reason="NEAR_ENTRY"):
    return {
        "shard": "steam",
        "match_id": match_id or f"m-{ep_id}",
        "episode_id": ep_id,
        "snapshot_id": "snap-eval",
        "rule_version": version,
        "label": label,
        "reason": reason,
    }


def _lbl(ep_id, value, reviewer="r1", split="holdout", *, match_id=None):
    return dict(
        zip(
            LABEL_COLUMNS,
            ("steam", match_id or f"m-{ep_id}", ep_id, split, reviewer, value, "", "", ""),
        )
    )


class TestTask013EvaluationProtocol(unittest.TestCase):
    """AC3, AC4 evaluation arithmetic, guards and CR-013-03 partial-label reporting."""

    def test_ac3_sample_determinism_match_split_and_not_run(self):
        episodes = []
        matches = {}
        for idx in range(12):
            m_id = f"m{idx}"
            matches[("steam", m_id)] = {"mode": "squad"}
            for ep_num in range(2):
                ep_id = f"ep-{idx}-{ep_num}"
                v01_label = _AMBIGUOUS if ep_num == 1 else _CANDIDATE
                episodes.append(_pred(ep_id, v01_label, THIRD_PARTY, match_id=m_id))
                episodes.append(_pred(ep_id, _CANDIDATE, TIME_BASELINE, match_id=m_id))

        plan = draw_sample(episodes, seed=42, size=4)
        self.assertEqual(plan, draw_sample(list(reversed(episodes)), seed=42, size=4))
        self.assertNotEqual(plan["matches"], draw_sample(episodes, seed=43, size=4)["matches"])

        dev_matches = {tuple(m) for m in plan["matches"]["dev"]}
        hold_matches = {tuple(m) for m in plan["matches"]["holdout"]}
        self.assertEqual(dev_matches & hold_matches, set())
        match_of = {r["episode_id"]: (r["shard"], r["match_id"]) for r in episodes}
        for ep in plan["sets"]["dev"]:
            self.assertIn(match_of[ep], dev_matches)
        for ep in plan["sets"]["holdout"]:
            self.assertIn(match_of[ep], hold_matches)
        for ep in plan["sets"]["diagnostic"]:
            self.assertIn(match_of[ep], dev_matches)
        self.assertTrue(plan["sets"]["diagnostic"])
        self.assertEqual(set(plan["sets"]["dev"]) & set(plan["sets"]["diagnostic"]), set())

        # Missing human labels -> NOT RUN; decision refused without labels.
        rep = evaluate(episodes, matches, plan, [])
        self.assertEqual((rep["status"], rep["reason"], rep["decision"], rep["seed"]), ("NOT RUN", "no_human_labels", "NOT RUN", 42))
        for part in rep["sets"].values():
            self.assertEqual((part["status"], part["rules"], part["reviewers"]), ("NOT RUN", "NOT RUN", 0))
        with self.assertRaises(ValueError):
            evaluate(episodes, matches, plan, [], decision=("keep", "no_labels"))

    def test_ac3_cr013_03_partial_labels_sample_below_target(self):
        # 50 planned holdout episodes across 10 matches (5 per match).
        names = [f"e{i}" for i in range(50)]
        match_of_10 = {name: f"m{i % 10}" for i, name in enumerate(names)}
        episodes_10 = [
            _pred(name, _CANDIDATE, ver, match_id=match_of_10[name])
            for ver in (THIRD_PARTY, TIME_BASELINE)
            for name in names
        ]
        keys_10 = sorted({("steam", m) for m in match_of_10.values()})
        plan_10 = {
            "seed": 7,
            "holdout_fraction": 0.5,
            "snapshot_ids": ["snap-eval"],
            "rule_versions": sorted((THIRD_PARTY, TIME_BASELINE)),
            "matches": {"dev": [], "holdout": [list(k) for k in keys_10]},
            "sets": {"dev": [], "holdout": names, "diagnostic": []},
        }
        matches_10 = dict.fromkeys(keys_10, {"mode": "squad"})

        # Case A: 1 labelled episode (1 match) out of 50 planned / 10 planned matches.
        # Case B: 49 labelled episodes (10 matches) -> still below target episodes (50).
        # Case C: 50 labelled episodes (10 matches) -> meets target.
        for subset, exp_matches, exp_below, exp_not_twice in (
            (names[:1], 1, True, True),
            (names[:49], 10, True, True),
            (names, 10, False, False),
        ):
            with self.subTest(labelled=len(subset)):
                labels = [
                    _lbl(name, "yes", rev, match_id=match_of_10[name])
                    for name in subset
                    for rev in ("r1", "r2")
                ]
                rep = evaluate(episodes_10, matches_10, plan_10, labels, blind_reviewers=("r1", "r2"))
                hold = rep["sets"]["holdout"]
                self.assertEqual(
                    (hold["episodes"], hold["matches"], hold["labelled"], hold["labelled_matches"]),
                    (50, 10, len(subset), exp_matches),
                )
                self.assertEqual("holdout_sample_below_target" in rep["limits"], exp_below)
                self.assertEqual("holdout_not_every_episode_labelled_twice" in rep["limits"], exp_not_twice)
                self.assertNotIn("holdout_fewer_than_two_blind_reviewers", rep["limits"])

        # Case D: 50 labelled episodes across only 9 distinct matches -> still below target matches (10).
        match_of_9 = {name: f"m{i % 9}" for i, name in enumerate(names)}
        episodes_9 = [
            _pred(name, _CANDIDATE, ver, match_id=match_of_9[name])
            for ver in (THIRD_PARTY, TIME_BASELINE)
            for name in names
        ]
        keys_9 = sorted({("steam", m) for m in match_of_9.values()})
        plan_9 = {**plan_10, "matches": {"dev": [], "holdout": [list(k) for k in keys_9]}}
        labels_9 = [
            _lbl(name, "yes", rev, match_id=match_of_9[name])
            for name in names
            for rev in ("r1", "r2")
        ]
        rep_9 = evaluate(
            episodes_9, dict.fromkeys(keys_9, {"mode": "squad"}), plan_9, labels_9,
            blind_reviewers=("r1", "r2"),
        )
        hold_9 = rep_9["sets"]["holdout"]
        self.assertEqual((hold_9["labelled"], hold_9["labelled_matches"]), (50, 9))
        self.assertIn("holdout_sample_below_target", rep_9["limits"])
        print(
            "EVIDENCE_CR013_03 partial_1of50_below=true partial_49of50_below=true "
            "full_50_9matches_below=true full_50_10matches_below=false",
            flush=True,
        )

    def test_ac4_confusion_metrics_zero_div_errors_consensus_and_guards(self):
        v01 = {
            "a": (_CANDIDATE, "NEAR_ENTRY"),
            "b": (_CANDIDATE, "NEAR_ENTRY"),
            "c": (_NEGATIVE, "DISTANT_ONLY"),
            "d": (_NEGATIVE, "NO_ENTRY"),
            "e": (_AMBIGUOUS, "TRUNCATED"),
            "f": (_CANDIDATE, "NEAR_ENTRY"),
        }
        episodes = [
            _pred(k, lbl, THIRD_PARTY, reason=rsn) for k, (lbl, rsn) in v01.items()
        ] + [
            _pred(k, _AMBIGUOUS, TIME_BASELINE, reason="TRUNCATED") for k in v01
        ]
        matches = {("steam", f"m-{k}"): {"mode": "squad-fpp"} for k in v01}
        plan = {
            "seed": 5,
            "holdout_fraction": 0.5,
            "snapshot_ids": ["snap-eval"],
            "rule_versions": sorted((THIRD_PARTY, TIME_BASELINE)),
            "matches": {"dev": [], "holdout": [["steam", f"m-{k}"] for k in v01]},
            "sets": {"dev": [], "holdout": list(v01), "diagnostic": []},
        }
        # Human ground truth: a=yes, b=no, c=yes, d=no, e=yes; f disagrees (r1=yes, r2=no -> uncertain).
        human_r1 = {"a": "yes", "b": "no", "c": "yes", "d": "no", "e": "yes", "f": "yes"}
        labels = [_lbl(k, v, "r1") for k, v in human_r1.items()] + [
            _lbl(k, "no" if k == "f" else v, "r2") for k, v in human_r1.items()
        ]

        rep = evaluate(episodes, matches, plan, labels, blind_reviewers=("r1",))
        hold = rep["sets"]["holdout"]
        self.assertEqual(
            (hold["yes"], hold["no"], hold["uncertain"], hold["reviewers"], hold["blind_reviewers"], hold["labelled_twice"]),
            (3, 2, 1, 2, 1, 6),
        )
        self.assertAlmostEqual(hold["agreement"], 5 / 6)
        self.assertEqual(rep["decision"], "PENDING")
        self.assertIn("holdout_fewer_than_two_blind_reviewers", rep["limits"])

        r_v01 = hold["rules"][THIRD_PARTY]
        self.assertEqual([r_v01[k] for k in ("TP", "FP", "TN", "FN", "abstained")], [1, 1, 1, 1, 1])
        self.assertAlmostEqual(r_v01["precision"], 0.5)
        self.assertAlmostEqual(r_v01["recall"], 0.5)
        self.assertAlmostEqual(r_v01["f1"], 0.5)
        self.assertAlmostEqual(r_v01["coverage"], 0.8)
        self.assertAlmostEqual(r_v01["recall_all"], 1 / 3)
        self.assertEqual(
            {(e["mode"], e["error"], e["reason"], e["n"]) for e in r_v01["errors"]},
            {
                ("squad-fpp", "FP", "NEAR_ENTRY", 1),
                ("squad-fpp", "FN", "DISTANT_ONLY", 1),
                ("squad-fpp", "abstained", "TRUNCATED", 1),
            },
        )

        # Baseline abstained on all 5 resolved episodes -> precision/recall/f1 are N/A, coverage/recall_all 0.0.
        r_base = hold["rules"][TIME_BASELINE]
        self.assertEqual(
            [r_base[k] for k in ("precision", "recall", "f1", "coverage", "recall_all", "abstained")],
            ["N/A", "N/A", "N/A", 0.0, 0.0, 5],
        )

        # Zero-denominator N/A when all human labels are uncertain, or when no human yes exists.
        all_unc = [_lbl("f", "yes", "r1"), _lbl("f", "no", "r2")]
        rep_unc = evaluate(episodes, matches, plan, all_unc)
        m_unc = rep_unc["sets"]["holdout"]["rules"][THIRD_PARTY]
        self.assertEqual(
            [m_unc[k] for k in ("precision", "recall", "f1", "coverage", "recall_all")],
            ["N/A", "N/A", "N/A", "N/A", "N/A"],
        )
        no_yes = [_lbl("d", "no", "r1"), _lbl("d", "no", "r2")]
        rep_noyes = evaluate(episodes, matches, plan, no_yes)
        m_noyes = rep_noyes["sets"]["holdout"]["rules"][THIRD_PARTY]
        self.assertEqual(
            [m_noyes[k] for k in ("TN", "precision", "recall", "f1", "coverage", "recall_all")],
            [1, "N/A", "N/A", "N/A", 1.0, "N/A"],
        )

        # Consensus resolves disagreement without changing pre-discussion agreement or reviewer count.
        rep_cons = evaluate(
            episodes, matches, plan, labels + [_lbl("f", "yes", "consensus")],
            blind_reviewers=("r1", "r2"), decision=("fix", "address_distant_fn"),
        )
        h_cons = rep_cons["sets"]["holdout"]
        self.assertEqual((h_cons["yes"], h_cons["uncertain"], h_cons["reviewers"]), (4, 0, 2))
        self.assertAlmostEqual(h_cons["agreement"], 5 / 6)
        self.assertEqual((rep_cons["decision"], rep_cons["rationale"]), ("fix", "address_distant_fn"))

        # Negative guards: rule as reviewer, unknown label, bad CSV, unlocked version on holdout.
        good = labels[0]
        for bad_patch in (
            {"reviewer": THIRD_PARTY},
            {"reviewer": TIME_BASELINE},
            {"reviewer": ""},
            {"label": "candidate"},
            {"split": "dev"},
            {"match_id": "wrong"},
            {"episode_id": "unknown"},
            {"evidence_start_utc": "not-a-time"},
        ):
            with self.subTest(bad_patch=bad_patch), self.assertRaises(ValueError):
                evaluate(episodes, matches, plan, [{**good, **bad_patch}])
        with self.assertRaises(ValueError):
            evaluate(episodes, matches, plan, [good, good])

        unlocked_ver = THIRD_PARTY + "-gap10"
        unlocked_plan = {
            **plan,
            "rule_versions": [unlocked_ver],
            "sets": {"dev": [], "holdout": ["a"], "diagnostic": []},
        }
        with self.assertRaisesRegex(ValueError, "locked"):
            evaluate(
                [_pred("a", _CANDIDATE, unlocked_ver)],
                matches,
                unlocked_plan,
                [_lbl("a", "yes", "r1")],
            )

        with tempfile.TemporaryDirectory(prefix="wwdm-t013-csv-") as tmp:
            csv_path = Path(tmp) / "labels.csv"
            with open(csv_path, "w", encoding="utf-8", newline="") as handle:
                writer = csv.DictWriter(handle, LABEL_COLUMNS)
                writer.writeheader()
                writer.writerows(labels)
            self.assertEqual(load_labels(csv_path), labels)
            csv_path.write_text("episode_id,label\na,yes\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                load_labels(csv_path)

        print(
            f"EVIDENCE_AC4_EVAL v01_f1={r_v01['f1']:.2f} v01_cov={r_v01['coverage']:.2f} "
            f"v01_recall_all={r_v01['recall_all']:.3f} base_f1={r_base['f1']}",
            flush=True,
        )


if __name__ == "__main__":
    unittest.main()
