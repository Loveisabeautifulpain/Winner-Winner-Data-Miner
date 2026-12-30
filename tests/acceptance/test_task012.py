"""Independent acceptance test suite for WWDM TASK-012 (Tournament & Live Simulation).

Expected outcomes derived from tasks/TASK-012.md, docs/product/requirements.md (DATA05),
docs/product/analytics.md, docs/architecture/data-model.md, docs/architecture/streaming.md,
docs/testing/fixtures.md (F012), and docs/testing/test-strategy.md.
Uses disposable PostgreSQL databases on WWDM_PG_DSN, temp directories, and offline
synthetic data only. Real tournament verification requires TASK-005 (NOT RUN).
"""

import hashlib
import itertools
import json
import os
import re
import tempfile
import unittest
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest import mock

import psycopg
from psycopg import conninfo, errors, sql
from streamlit.testing.v1 import AppTest

from apps.dashboard import live, match_pages, tournament
from apps.dashboard.database import READER_ROLE, failure_code, open_reader
from apps.dashboard.tournament import Filters, Section
from pipelines.stream import SIMULATION, Ledger
from services.serving import (
    DEFINITION,
    CombatFact,
    Contribution,
    GoldMatch,
    GoldSnapshot,
    Participant,
    PhaseSpan,
    ServingError,
    StreamEvent,
    StreamSession,
    Team,
    Timeline,
    WindowContribution,
    canonical_state,
    connect,
    current,
    install,
    publish_snapshot,
    read_ledger,
    write_sessions,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
APP_FILE = REPO_ROOT / "apps" / "dashboard" / "match_app.py"
APP_TIMEOUT_S = 60

SIM_A = "00000000-0000-4000-8000-00000001200a"
SIM_B = "00000000-0000-4000-8000-00000001200b"
SIM_C = "00000000-0000-4000-8000-00000001200c"
SIM_D = "00000000-0000-4000-8000-00000001200d"
SIM_E = "00000000-0000-4000-8000-00000001200e"
SIM_F = "00000000-0000-4000-8000-00000001200f"

MATCHES_CONTRIB = Contribution("*", "matches", "*", 1)
_OFFSET = itertools.count(1)
_ZERO = Decimal(0)


def _rev(ch):
    return ch * 64 + "." + ch * 64


def _utc(day_str, seconds):
    minute, sec = divmod(seconds, 60)
    hour, minute = divmod(minute, 60)
    return f"{day_str}T{hour:02d}:{minute:02d}:{sec:02d}Z"


def _actor(team_id, account_id, x_m=0):
    return {
        "teamId": team_id,
        "accountId": account_id,
        "location": {"x": x_m * 100, "y": 0, "z": 0},
    }


def _ev(kind, seconds, day_str="2026-12-01", **fields):
    return {"_T": kind, "_D": _utc(day_str, seconds), **fields}


def _hit_ev(seconds, atk_team, atk_acc, vic_team, vic_acc, damage=10, x_m=10,
            day_str="2026-12-01"):
    return _ev(
        "LogPlayerTakeDamage",
        seconds,
        day_str=day_str,
        attacker=_actor(atk_team, atk_acc, 0),
        victim=_actor(vic_team, vic_acc, x_m),
        damage=damage,
        damageTypeCategory="Damage_Gun",
        damageCauserName="WeapHK416_C",
    )


def _kill_ev(seconds, killer_team, killer_acc, vic_team, vic_acc,
             day_str="2026-12-01"):
    return _ev(
        "LogPlayerKillV2",
        seconds,
        day_str=day_str,
        killer=_actor(killer_team, killer_acc, 0),
        victim=_actor(vic_team, vic_acc, 10),
    )


def _make_match_doc(
    match_id,
    rosters,
    *,
    shard="steam",
    map_name="Erangel_Main",
    mode="squad-fpp",
    duration=140,
    created_at="2026-12-01T00:00:00Z",
):
    included = []
    for roster in rosters:
        refs = []
        for person in roster.get("participants", []):
            pid = person["id"]
            refs.append({"type": "participant", "id": pid})
            stats = {"name": "PRIVATE_PLAYER_NAME", "timeSurvived": 90.0}
            if person.get("account_id") is not None:
                stats["playerId"] = person["account_id"]
            included.append(
                {"type": "participant", "id": pid, "attributes": {"stats": stats}}
            )
        r_stats = {}
        if "team_id" in roster:
            r_stats["teamId"] = roster["team_id"]
        if "rank" in roster:
            r_stats["rank"] = roster["rank"]
        included.append(
            {
                "type": "roster",
                "id": roster["id"],
                "attributes": {"stats": r_stats},
                "relationships": {"participants": {"data": refs}},
            }
        )
    return {
        "data": {
            "type": "match",
            "id": match_id,
            "attributes": {
                "createdAt": created_at,
                "mapName": map_name,
                "gameMode": mode,
                "matchType": "official",
                "duration": duration,
                "shardId": shard,
            },
        },
        "included": included,
    }


def _write_bronze_pair(data_root, shard, match_id, match_doc, telemetry_doc):
    root = Path(data_root)
    match_raw = json.dumps(match_doc, separators=(",", ":")).encode("utf-8")
    tel_raw = json.dumps(telemetry_doc, separators=(",", ":")).encode("utf-8")
    match_sha = hashlib.sha256(match_raw).hexdigest()
    tel_sha = hashlib.sha256(tel_raw).hexdigest()
    manifest = {
        "schema_version": 1,
        "shard": shard,
        "match_id": match_id,
        "fetched_at": "2026-12-01T00:10:00Z",
        "match_bytes": len(match_raw),
        "telemetry_bytes": len(tel_raw),
        "match_sha256": match_sha,
        "telemetry_sha256": tel_sha,
        "telemetry_verification": "asset_link",
        "status": "complete",
    }
    manifest_raw = (json.dumps(manifest, separators=(",", ":")) + "\n").encode("utf-8")
    for kind, content in (
        ("matches", match_raw),
        ("telemetry", tel_raw),
        ("manifests", manifest_raw),
    ):
        target = root / "bronze" / kind / shard / f"{match_id}.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
    return {
        "match_sha256": match_sha,
        "telemetry_sha256": tel_sha,
        "revision": f"{match_sha}.{tel_sha}",
    }


def _write_frozen_manifest(manifest_dir, snapshot_id, entries):
    path = Path(manifest_dir) / f"{snapshot_id}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    doc = {"schema_version": 1, "snapshot_id": snapshot_id, "matches": entries}
    path.write_text(json.dumps(doc, separators=(",", ":")), encoding="utf-8")
    return path


class _SimFixture:
    """Self-contained Bronze + Kafka record builder feeding a real TASK-009 Ledger."""

    def __init__(
        self,
        root,
        match_id,
        telemetry,
        rosters,
        *,
        simulation_id,
        shard="steam",
        source_type="steam",
        tournament_id=None,
        map_name="Erangel_Main",
        mode="squad-fpp",
        playback_speed=5.0,
    ):
        self.root = Path(root)
        self.match_id = match_id
        self.telemetry = telemetry
        self.simulation_id = simulation_id
        self.shard = shard
        self.source_type = source_type
        self.tournament_id = tournament_id
        self.playback_speed = playback_speed
        match_doc = _make_match_doc(
            match_id, rosters, shard=shard, map_name=map_name, mode=mode
        )
        self.digests = _write_bronze_pair(
            self.root / "data", shard, match_id, match_doc, telemetry
        )
        self.revision = self.digests["revision"]
        self.snapshot_id = f"snap-{shard}-{match_id}-{self.revision[:8]}"
        _write_frozen_manifest(
            self.root / "manifests",
            self.snapshot_id,
            [
                {
                    "shard": shard,
                    "match_id": match_id,
                    "source_type": source_type,
                    "tournament_id": tournament_id,
                    "match_sha256": self.digests["match_sha256"],
                    "telemetry_sha256": self.digests["telemetry_sha256"],
                }
            ],
        )

    def _row(self, doc):
        key = json.dumps(
            [self.simulation_id, self.shard, self.match_id], separators=(",", ":")
        ).encode("utf-8")
        return {
            "topic": "wwdm.events.simulation.v1",
            "partition": 0,
            "offset": next(_OFFSET),
            "key": key,
            "value": json.dumps(doc, separators=(",", ":")).encode("utf-8"),
            "headers": [
                ("snapshot_id", self.snapshot_id.encode("ascii")),
                ("revision", self.revision.encode("ascii")),
            ],
        }

    def events(self, *indices):
        chosen = indices if indices else tuple(range(len(self.telemetry)))
        rows = []
        for idx in chosen:
            raw = self.telemetry[idx]
            rows.append(
                self._row(
                    {
                        "schema_version": 1,
                        "source_type": self.source_type,
                        "shard": self.shard,
                        "match_id": self.match_id,
                        "tournament_id": self.tournament_id,
                        "event_index": idx,
                        "event_id": json.dumps(
                            [self.shard, self.match_id, idx], separators=(",", ":")
                        ),
                        "event_type": raw["_T"],
                        "payload": raw,
                        "event_time": raw["_D"],
                        "simulation_id": self.simulation_id,
                        "simulation_time": "2026-12-29T00:00:00Z",
                        "playback_speed": self.playback_speed,
                        "ingestion_time": "2026-12-29T00:00:00Z",
                    }
                )
            )
        return rows

    def controls(self):
        indices = sorted(
            range(len(self.telemetry)), key=lambda i: (self.telemetry[i]["_D"], i)
        )
        digest_lines = "".join(
            json.dumps([self.shard, self.match_id, i], separators=(",", ":")) + "\n"
            for i in indices
        )
        digest = hashlib.sha256(digest_lines.encode("utf-8")).hexdigest()
        truncated = all(self.telemetry[i]["_T"] != "LogMatchEnd" for i in indices)
        return [
            self._row(
                {
                    "schema_version": 1,
                    "control_type": kind,
                    "simulation_id": self.simulation_id,
                    "shard": self.shard,
                    "match_id": self.match_id,
                    "truncated": truncated,
                    "expected_count": len(indices),
                    "sent_count": len(indices),
                    "rejected_count": 0,
                    "event_id_sha256": digest,
                }
            )
            for kind in ("MatchEnd", "StreamComplete")
        ]


def _f012_rosters():
    return [
        {
            "id": "r1",
            "team_id": 1,
            "rank": 1,
            "participants": [{"id": "p1", "account_id": "account.f012_t1"}],
        },
        {
            "id": "r2",
            "team_id": 2,
            "rank": 2,
            "participants": [{"id": "p2", "account_id": "account.f012_t2"}],
        },
    ]


def _f012_telemetry():
    return [
        _ev("LogMatchStart", 0),
        _ev("LogPhaseChange", 10, phase=1),
        _hit_ev(30, 1, "account.f012_t1", 2, "account.f012_t2", damage=10, x_m=15),
        _kill_ev(70, 1, "account.f012_t1", 2, "account.f012_t2"),
        _ev("LogMatchEnd", 90),
    ]


def _past_match(
    match_id,
    *,
    start_at,
    end_at,
    damage=0,
    late_damage=None,
    map_name="Erangel_Main",
    mode="squad-fpp",
    phase_begin=10,
    phase_end=90,
    hit_s=30,
    late_hit_s=80,
    shard="steam",
    rev_char="a",
):
    facts = []
    if damage is not None and damage > 0:
        facts.append(CombatFact(5, "hit", Decimal(hit_s), "1", "1", Decimal(damage)))
    if late_damage is not None and late_damage > 0:
        facts.append(
            CombatFact(6, "hit", Decimal(late_hit_s), "1", "1", Decimal(late_damage))
        )
    contribs = [MATCHES_CONTRIB]
    if facts:
        contribs.append(
            Contribution(
                "1",
                "team_damage",
                "1",
                len(facts),
                sum((f.damage for f in facts), _ZERO),
            )
        )
    timeline = Timeline(
        tuple(facts), (PhaseSpan("1", Decimal(phase_begin), Decimal(phase_end)),)
    )
    return GoldMatch(
        shard=shard,
        match_id=match_id,
        revision=_rev(rev_char),
        contributions=tuple(contribs),
        source_type="steam",
        map=map_name,
        mode=mode,
        roster_valid=True,
        start_at=start_at,
        end_at=end_at,
        timeline=timeline,
    )


def _tourney_match(
    match_id,
    tournament_id,
    contribs=(),
    *,
    shard="tournament",
    map_name="Erangel_Main",
    mode="squad-fpp",
    created_at="2026-12-01T00:00:00Z",
    roster_valid=True,
    teams=(),
    participants=(),
    rev_char="a",
):
    return GoldMatch(
        shard=shard,
        match_id=match_id,
        revision=_rev(rev_char),
        contributions=(MATCHES_CONTRIB, *contribs),
        source_type="tournament",
        tournament_id=tournament_id,
        map=map_name,
        mode=mode,
        roster_valid=roster_valid,
        created_at=created_at,
        teams=tuple(teams),
        participants=tuple(participants),
    )


def _rich_tournament_snapshot_matches(linked=True):
    """Independent synthetic multi-tournament dataset covering AC1 & AC2."""
    cup_a = "cupA" if linked else None
    cup_b = "cupB" if linked else None
    matches = [
        # cupA m1: two distance bins & two phases for AK, unknown weapon, null player_key,
        # missing rank on team 2.
        _tourney_match(
            "m1",
            cup_a,
            (
                Contribution("1", "team_damage", "1", 2, Decimal(35)),
                Contribution("1", "team_damage", "2", 1, Decimal(15)),
                Contribution("1", "team_kills", "1", 2),
                Contribution("1", "team_kills", "2", 1),
                Contribution("1", "player_damage", "account.secret_alpha", 2, Decimal(35)),
                Contribution("1", "player_damage", "account.secret_beta", 1, Decimal(15)),
                Contribution("1", "player_kills", "account.secret_alpha", 2),
                Contribution("1", "player_kills", "account.secret_beta", 1),
                Contribution("1", "weapon_hits", "AK", 2, Decimal(25), "[0,10)"),
                Contribution("2", "weapon_hits", "AK", 1, Decimal(10), "[10,50)"),
                Contribution("1", "weapon_hits", "M4", 1, Decimal(15), "[0,10)"),
                Contribution("1", "weapon_hits", "unknown", 1, Decimal(0), "*"),
                Contribution("1", "weapon_kills", "AK", 1, None, "[0,10)"),
                Contribution("2", "weapon_kills", "AK", 1, None, "[10,50)"),
                Contribution("1", "weapon_kills", "unknown", 1, None, "*"),
            ),
            created_at="2026-12-01T00:00:00Z",
            teams=(Team("1", 1), Team("2", None)),
            participants=(
                Participant("p1", "account.secret_alpha", "1"),
                Participant("p2", "account.secret_beta", "2"),
                Participant("p3", None, "2"),
            ),
        ),
        # cupA m2: second eligible match for secret_alpha on later date, zero kills/damage.
        _tourney_match(
            "m2",
            cup_a,
            created_at="2026-12-03T00:00:00Z",
            teams=(Team("7", 1),),
            participants=(Participant("p1", "account.secret_alpha", "7"),),
        ),
        # cupA m3: roster_valid=False and missing match_date, team rank present -> kills/damage None.
        _tourney_match(
            "m3",
            cup_a,
            created_at=None,
            roster_valid=False,
            teams=(Team("1", 2),),
            participants=(Participant("p1", "account.secret_alpha", "1"),),
        ),
        # cupA m4: different map & mode (Miramar / duo-fpp), eligible with zero known kills.
        _tourney_match(
            "m4",
            cup_a,
            map_name="Miramar_Main",
            mode="duo-fpp",
            created_at="2026-12-02T00:00:00Z",
            teams=(Team("1", 1),),
        ),
        # cupA on second shard with SAME match_id and SAME player_key -> must stay separate.
        _tourney_match(
            "m1",
            cup_a,
            (
                Contribution("1", "team_damage", "1", 1, Decimal(20)),
                Contribution("1", "team_kills", "1", 1),
                Contribution("1", "player_damage", "account.secret_alpha", 1, Decimal(20)),
                Contribution("1", "player_kills", "account.secret_alpha", 1),
            ),
            shard="tournament_alt",
            created_at="2026-12-01T00:00:00Z",
            teams=(Team("1", 1),),
            participants=(Participant("p1", "account.secret_alpha", "1"),),
        ),
        # cupB m5: same Erangel/squad-fpp cohort as cupA, AK only (M4 absent -> share 0).
        _tourney_match(
            "m5",
            cup_b,
            (
                Contribution("1", "team_damage", "1", 1, Decimal(20)),
                Contribution("1", "team_kills", "1", 1),
                Contribution("1", "weapon_hits", "AK", 1, Decimal(20), "[0,10)"),
                Contribution("1", "weapon_kills", "AK", 1, None, "[0,10)"),
            ),
            created_at="2026-12-01T00:00:00Z",
            teams=(Team("1", 1),),
        ),
        # cupB m6: Miramar/duo-fpp with known kills -> compare kill_share with cupA m4 gives no_known_kills.
        _tourney_match(
            "m6",
            cup_b,
            (
                Contribution("1", "team_damage", "1", 2, Decimal(40)),
                Contribution("1", "team_kills", "1", 2),
                Contribution("1", "weapon_hits", "AK", 2, Decimal(40), "[0,10)"),
                Contribution("1", "weapon_kills", "AK", 2, None, "[0,10)"),
            ),
            map_name="Miramar_Main",
            mode="duo-fpp",
            created_at="2026-12-02T00:00:00Z",
            teams=(Team("1", 1),),
        ),
        # cupB m7: Sanhok cohort absent from cupA -> missing_sample.
        _tourney_match(
            "m7",
            cup_b,
            map_name="Sanhok_Main",
            mode="squad-fpp",
            created_at="2026-12-01T00:00:00Z",
            teams=(Team("1", 1),),
        ),
        # cupB m8: unknown map -> cohort_unknown.
        _tourney_match(
            "m8",
            cup_b,
            map_name="unknown",
            mode="squad-fpp",
            created_at="2026-12-01T00:00:00Z",
            teams=(Team("1", 1),),
        ),
        # Always-unlinked tournament match -> must never enter tournament listings or stats.
        _tourney_match(
            "m_unlinked",
            None,
            (
                Contribution("1", "team_damage", "1", 1, Decimal(999)),
                Contribution("1", "team_kills", "1", 9),
            ),
            created_at="2026-12-01T00:00:00Z",
            teams=(Team("1", 1),),
        ),
        # Steam match -> must remain strictly separated from tournament area.
        GoldMatch(
            shard="steam",
            match_id="s1",
            revision=_rev("b"),
            contributions=(
                MATCHES_CONTRIB,
                Contribution("1", "team_damage", "1", 1, Decimal(777)),
            ),
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            created_at="2026-12-01T00:00:00Z",
        ),
    ]
    return tuple(matches)


class TestTask012PureContract(unittest.TestCase):
    """Pure presentation, label, figure, and filter validation checks."""

    def test_null_is_never_rendered_as_zero_and_clock_formats(self):
        self.assertEqual(
            [
                match_pages.show(val)
                for val in (None, 0, Decimal(0), Decimal("3.250"), False, True)
            ],
            ["thiếu dữ liệu", "0", "0", "3.25", "không", "có"],
        )
        self.assertEqual(
            [match_pages.show_clock(val) for val in (None, 0, Decimal("65.9"))],
            ["thiếu dữ liệu", "0:00", "1:05"],
        )

    def test_figures_drop_missing_values_and_preserve_zero(self):
        w_fig = match_pages.window_figure(
            [
                {"phase": "1", "window_start_s": 0, "hits": 0},
                {"phase": "1", "window_start_s": 60, "hits": None},
                {"phase": "2", "window_start_s": 120, "hits": 4},
            ],
            "hits",
        )
        self.assertEqual(
            [(t.name, list(t.x), list(t.y)) for t in w_fig.data],
            [("Phase 1", [0], [0]), ("Phase 2", [120], [4])],
        )
        k_fig = match_pages.weapon_figure(
            [
                {"tournament_id": "cupA", "weapon_id": "AK", "kill_share": Decimal("0.75")},
                {"tournament_id": "cupA", "weapon_id": "M4", "kill_share": Decimal("0")},
                {"tournament_id": "cupA", "weapon_id": "unknown", "kill_share": None},
            ]
        )
        (trace,) = k_fig.data
        self.assertEqual((trace.name, list(trace.x), list(trace.y)), ("cupA", ["AK", "M4"], [0.75, 0.0]))

    def test_simulation_labels_error_redaction_and_invalid_filters(self):
        for src, tid, expected_token in (
            ("steam", None, "Steam"),
            ("tournament", "cupA", "cupA"),
            ("tournament", None, "chưa xác minh"),
            ("unknown", None, "chưa xác minh"),
        ):
            label = live.source_label({"source_type": src, "tournament_id": tid})
            self.assertTrue(label.startswith("MÔ PHỎNG"))
            self.assertIn(expected_token, label)
            self.assertNotIn("live chính thức đang phát", label)

        err = psycopg.OperationalError("host=db.secret.local password=my_pw")
        code = failure_code(err)
        self.assertEqual(code, "disconnected")
        self.assertNotIn("secret", match_pages.reason_text(code))
        self.assertNotIn("my_pw", match_pages.reason_text(code))

        with self.assertRaises(ValueError):
            Filters(team_id="1")


class TestTask012Acceptance(unittest.TestCase):
    """End-to-end independent QA acceptance tests for TASK-012 (AC1-AC4, F012, safety)."""

    @classmethod
    def setUpClass(cls):
        cls._evidence = {
            "suite": "TASK-012-QA",
            "ac1_linked_matches": 0,
            "ac1_unlinked_excluded": 0,
            "ac1_player_shards_isolated": False,
            "ac1_weapon_eligible_matches_distinct": False,
            "ac1_comparison_cohorts_verified": 0,
            "ac1_cr012_01_chart_cases_verified": 0,
            "ac1_cr012_02_coverage_cohorts_verified": 0,
            "ac1_cr012_02_zero_denominators_verified": 0,
            "ac1_cr012_02_invalid_roster_weapons_excluded": False,
            "ac2_lost_link_filters_verified": 0,
            "ac2_ranked_separated": False,
            "ac2_steam_sim_labelled": False,
            "ac3_two_sessions_isolated": False,
            "ac3_tie_places_verified": False,
            "ac3_alive_counterexamples_verified": 0,
            "ac3_stale_disconnect_recovered": False,
            "ac4_f012_baseline_n": None,
            "ac4_f012_baseline_damage": None,
            "ac4_cutoff_pinned": False,
            "ac4_identity_and_phase_hidden": False,
            "safety_reader_writes_blocked": 0,
            "safety_canonical_invariant": False,
            "safety_ui_redaction_verified": False,
            "real_tournament_005": "NOT RUN",
        }

    @classmethod
    def tearDownClass(cls):
        print("EVIDENCE", json.dumps(cls._evidence, sort_keys=True), flush=True)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="wwdm-qa012-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

        admin = connect()
        self.addCleanup(admin.close)
        dbname = "wwdm_qa012_" + uuid.uuid4().hex
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(dbname)))
        self.addCleanup(
            admin.execute,
            sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(dbname)),
        )
        self.dsn = conninfo.make_conninfo(os.environ["WWDM_PG_DSN"], dbname=dbname)
        self.conn = connect(self.dsn)
        self.addCleanup(self.conn.close)
        install(self.conn)

        env_patch = mock.patch.dict(os.environ, {"WWDM_PG_DSN": self.dsn})
        env_patch.start()
        self.addCleanup(env_patch.stop)

    def _publish(self, snapshot_id, *matches, metric_version="spark_batch_v1"):
        gen = current(self.conn)["generation"]
        publish_snapshot(
            self.conn,
            GoldSnapshot(snapshot_id, metric_version, matches),
            expected_generation=gen,
        )

    def _load_tournaments(self):
        conn = open_reader()
        try:
            return tournament.load_tournaments(conn)
        finally:
            conn.close()

    def _ingest_sim(
        self,
        ledger_name,
        fixture,
        *indices,
        controls=False,
        minimum=1,
    ):
        path = self.root / f"{ledger_name}.sqlite"
        with Ledger(
            path,
            SIMULATION,
            data_root=self.root / "data",
            manifest_dir=self.root / "manifests",
        ) as ledger:
            rows = fixture.events(*indices) + (fixture.controls() if controls else [])
            ledger.process(rows)
        write_sessions(
            self.conn,
            read_ledger(
                path,
                SIMULATION,
                playback_speeds={fixture.simulation_id: fixture.playback_speed},
            ),
            baseline_min_matches=minimum,
        )

    def _run_app(self, area):
        app = AppTest.from_file(str(APP_FILE), default_timeout=APP_TIMEOUT_S).run()
        self.assertFalse(app.exception)
        if app.radio(key="match_area").value != area:
            app.radio(key="match_area").set_value(area).run()
            self.assertFalse(app.exception)
        return app

    def _app_text(self, app):
        self.assertFalse(app.exception)
        parts = [
            item.value
            for kind in ("text", "info", "warning", "error", "caption")
            for item in getattr(app, kind)
        ]
        parts += [frame.value.to_csv() for frame in app.dataframe]
        return "\n".join(parts)

    def _dataframe_with(self, app, column):
        self.assertFalse(app.exception)
        matches = [
            frame.value for frame in app.dataframe if column in frame.value.columns
        ]
        self.assertEqual(len(matches), 1)
        return matches[0]

    # AC1

    def test_ac1_tournament_listing_results_players_weapons_and_comparison(self):
        self._publish("S-ac1", *_rich_tournament_snapshot_matches(linked=True))
        data = self._load_tournaments()
        self.assertIsNone(data.reason)
        self.assertEqual((len(data.matches), data.unlinked_count, data.steam_count), (9, 1, 1))

        # Listing: linked matches only, exact missing metadata, no unlinked/Steam leakage.
        listed = tournament.list_matches(data)
        self.assertIsNone(listed.reason)
        self.assertEqual(
            [
                (r["tournament_id"], r["shard"], r["match_id"], r["team_count"], r["missing"])
                for r in listed.rows
            ],
            [
                ("cupA", "tournament", "m1", 2, ("rank",)),
                ("cupA", "tournament_alt", "m1", 1, ()),
                ("cupA", "tournament", "m4", 1, ()),
                ("cupA", "tournament", "m2", 1, ()),
                ("cupA", "tournament", "m3", 1, ("match_date", "roster")),
                ("cupB", "tournament", "m5", 1, ()),
                ("cupB", "tournament", "m7", 1, ()),
                ("cupB", "tournament", "m8", 1, ("map",)),
                ("cupB", "tournament", "m6", 1, ()),
            ],
        )

        # Match results by team: source rank per match only, roster_valid=False -> kills/damage None.
        teams = tournament.list_teams(data, Filters(tournament_id="cupA"))
        self.assertEqual(
            [
                (r["shard"], r["match_id"], r["team_id"], r["rank"], r["kills"], r["damage"])
                for r in teams.rows
            ],
            [
                ("tournament", "m1", "1", 1, 2, Decimal(35)),
                ("tournament", "m1", "2", None, 1, Decimal(15)),
                ("tournament", "m2", "7", 1, 0, Decimal(0)),
                ("tournament", "m3", "1", 2, None, None),
                ("tournament", "m4", "1", 1, 0, Decimal(0)),
                ("tournament_alt", "m1", "1", 1, 1, Decimal(20)),
            ],
        )

        # Players: isolated by (shard, player_key), aliased, null keys excluded and counted separately.
        alias_a = tournament.player_alias("tournament", "account.secret_alpha")
        alias_a_alt = tournament.player_alias("tournament_alt", "account.secret_alpha")
        alias_b = tournament.player_alias("tournament", "account.secret_beta")
        self.assertNotEqual(alias_a, alias_a_alt)
        players = tournament.list_players(data, Filters(tournament_id="cupA"))
        self.assertEqual(
            [
                (
                    r["player"],
                    r["match_count"],
                    r["eligible_count"],
                    r["missing_count"],
                    r["kills"],
                    r["damage"],
                    r["kills_per_match"],
                    r["damage_per_match"],
                )
                for r in players.rows
            ],
            [
                (alias_a, 3, 2, 1, 2, Decimal(35), Decimal(1), Decimal("17.5")),
                (alias_a_alt, 1, 1, 0, 1, Decimal(20), Decimal(1), Decimal(20)),
                (alias_b, 1, 1, 0, 1, Decimal(15), Decimal(1), Decimal(15)),
            ],
        )
        self.assertEqual(tournament.missing_players(data), 1)
        self.assertEqual(
            tournament.missing_players(data, Filters(match=("tournament", "m1"), team_id="1")),
            0,
        )
        self.assertEqual(
            tournament.missing_players(data, Filters(match=("tournament", "m1"), team_id="2")),
            1,
        )

        # Roster-invalid match alone -> None kills/damage/per_match (never 0).
        (m3_player,) = tournament.list_players(
            data, Filters(match=("tournament", "m3"))
        ).rows
        self.assertEqual(
            (m3_player["match_count"], m3_player["eligible_count"], m3_player["kills"],
             m3_player["damage"], m3_player["kills_per_match"], m3_player["damage_per_match"]),
            (1, 0, None, None, None, None),
        )

        # Weapons: multi-phase & multi-distance-bin rows in m1 count as 1 distinct match;
        # shares exclude unknown from denominator.
        weapons = tournament.list_weapons(data, Filters(tournament_id="cupA"))
        self.assertEqual(
            [
                (
                    r["weapon_id"],
                    r["eligible_count"],
                    r["hits"],
                    r["kills"],
                    r["damage"],
                    r["hit_share"],
                    r["kill_share"],
                )
                for r in weapons.rows
            ],
            [
                ("AK", 1, 3, 2, Decimal(35), Decimal(3) / 4, Decimal(1)),
                ("M4", 1, 1, 0, Decimal(15), Decimal(1) / 4, Decimal(0)),
                ("unknown", 1, 1, 1, Decimal(0), None, None),
            ],
        )
        self.assertEqual(
            tournament.list_weapons(
                data, Filters(match=("tournament", "m1"), team_id="1")
            ),
            Section(reason="weapon_without_team"),
        )

        # Comparison: same (map, mode) only; handles absent weapon, no_known_kills,
        # missing_sample, cohort_unknown; rejects identical tournament IDs.
        with self.assertRaises(ValueError):
            tournament.compare_tournaments(data, "cupA", "cupA")

        compared = tournament.compare_tournaments(data, "cupA", "cupB")
        self.assertIsNone(compared.reason)
        by_key = {
            (r["map"], r["mode"], r["metric"], r["weapon_id"]): r
            for r in compared.rows
        }
        erangel_k = by_key[("Erangel_Main", "squad-fpp", "kills_per_match", None)]
        self.assertEqual(
            (erangel_k["left_n"], erangel_k["right_n"], erangel_k["reason"]),
            (3, 1, None),
        )
        self.assertEqual(erangel_k["left"], Decimal(4) / 3)
        self.assertEqual(erangel_k["right"], Decimal(1))
        self.assertEqual(erangel_k["difference"], Decimal(4) / 3 - Decimal(1))

        erangel_d = by_key[("Erangel_Main", "squad-fpp", "damage_per_match", None)]
        self.assertEqual(erangel_d["left"], Decimal(70) / 3)
        self.assertEqual(erangel_d["right"], Decimal(20))
        self.assertEqual(erangel_d["difference"], Decimal(70) / 3 - Decimal(20))

        self.assertEqual(
            (
                by_key[("Erangel_Main", "squad-fpp", "kill_share", "AK")]["difference"],
                by_key[("Erangel_Main", "squad-fpp", "kill_share", "M4")]["right"],
                by_key[("Erangel_Main", "squad-fpp", "kill_share", "M4")]["difference"],
            ),
            (Decimal(0), Decimal(0), Decimal(0)),
        )
        miramar_ak = by_key[("Miramar_Main", "duo-fpp", "kill_share", "AK")]
        self.assertEqual(
            (miramar_ak["left"], miramar_ak["right"], miramar_ak["difference"], miramar_ak["reason"]),
            (None, Decimal(1), None, "no_known_kills"),
        )
        self.assertEqual(
            by_key[("Miramar_Main", "duo-fpp", "kills_per_match", None)]["difference"],
            Decimal(-2),
        )
        self.assertEqual(
            (
                by_key[("Sanhok_Main", "squad-fpp", "kills_per_match", None)]["difference"],
                by_key[("Sanhok_Main", "squad-fpp", "kills_per_match", None)]["reason"],
            ),
            (None, "missing_sample"),
        )
        self.assertEqual(
            (
                by_key[("unknown", "squad-fpp", "kills_per_match", None)]["difference"],
                by_key[("unknown", "squad-fpp", "kills_per_match", None)]["reason"],
            ),
            (None, "cohort_unknown"),
        )

        # Date filter narrows comparison cleanly.
        date_cmp = tournament.compare_tournaments(
            data, "cupA", "cupB", Filters(date_from=date(2026, 12, 2), date_to=date(2026, 12, 2))
        )
        self.assertEqual({(r["map"], r["mode"]) for r in date_cmp.rows}, {("Miramar_Main", "duo-fpp")})

        cls = type(self)
        cls._evidence["ac1_linked_matches"] = len(listed.rows)
        cls._evidence["ac1_unlinked_excluded"] = data.unlinked_count
        cls._evidence["ac1_player_shards_isolated"] = True
        cls._evidence["ac1_weapon_eligible_matches_distinct"] = True
        cls._evidence["ac1_comparison_cohorts_verified"] = len(
            {(r["map"], r["mode"]) for r in compared.rows}
        )

    def test_ac1_cr012_01_weapon_chart_blocks_mismatched_tournament_comparison(self):
        # Independent UI verification for CR-012-01 (docs/product/analytics.md:38, AC1):
        # weapon chart must never plot multiple tournaments side by side across mismatched
        # map or mode conditions; chart is restricted to a single tournament with known kills.
        ak_kill = (Contribution("1", "weapon_kills", "AK", 1, None, "[0,10)"),)
        m4_kill = (Contribution("1", "weapon_kills", "M4", 1, None, "[0,10)"),)
        unk_kill = (Contribution("1", "weapon_kills", "unknown", 1, None, "*"),)
        cases_verified = 0

        # Case 1 (different map, same mode) & Case 2 (same map, different mode):
        for snap_id, m_beta_kwargs, chosen_tour in (
            ("S-cr01-diff-map", {"map_name": "Miramar_Main", "mode": "squad-fpp"}, "tour_alpha"),
            ("S-cr01-diff-mode", {"map_name": "Erangel_Main", "mode": "duo-fpp"}, "tour_beta"),
        ):
            with self.subTest(snapshot=snap_id):
                self._publish(
                    snap_id,
                    _tourney_match(
                        "cm1",
                        "tour_alpha",
                        ak_kill,
                        map_name="Erangel_Main",
                        mode="squad-fpp",
                        teams=(Team("1", 1),),
                    ),
                    _tourney_match(
                        "cm2",
                        "tour_beta",
                        m4_kill,
                        teams=(Team("1", 1),),
                        **m_beta_kwargs,
                    ),
                )
                app = self._run_app("Giải đấu")
                default_text = self._app_text(app)
                self.assertEqual(len(app.get("plotly_chart")), 0)
                self.assertIn("Chọn một giải để xem biểu đồ vũ khí.", default_text)

                cmp_df = self._dataframe_with(app, "Chênh lệch")
                self.assertEqual(set(cmp_df["Chênh lệch"]), {"thiếu dữ liệu"})
                self.assertEqual(
                    set(cmp_df["Lý do"]),
                    {"Một phía không có trận đủ điều kiện."},
                )

                app.selectbox(key="tournament_id").set_value(chosen_tour).run()
                single_text = self._app_text(app)
                self.assertNotIn("Chọn một giải để xem biểu đồ vũ khí.", single_text)
                self.assertEqual(len(app.get("plotly_chart")), 1)
                cases_verified += 1

        # Case 3 (two tournaments even on same map+mode still block ungrouped chart) &
        # Case 4 (counterexample: single tournament with unknown-only kills renders 0 charts).
        self._publish(
            "S-cr01-boundary",
            _tourney_match(
                "cm3",
                "tour_alpha",
                ak_kill + unk_kill,
                map_name="Erangel_Main",
                mode="squad-fpp",
                teams=(Team("1", 1),),
            ),
            _tourney_match(
                "cm4",
                "tour_beta",
                unk_kill,
                map_name="Erangel_Main",
                mode="squad-fpp",
                teams=(Team("1", 1),),
            ),
        )
        app_b = self._run_app("Giải đấu")
        self.assertEqual(len(app_b.get("plotly_chart")), 0)
        self.assertIn("Chọn một giải để xem biểu đồ vũ khí.", self._app_text(app_b))

        # Even after filtering both map and mode, selecting ALL tournaments stays blocked.
        app_b.selectbox(key="tournament_map").set_value("Erangel_Main").run()
        app_b.selectbox(key="tournament_mode").set_value("squad-fpp").run()
        self.assertEqual(len(app_b.get("plotly_chart")), 0)
        self.assertIn("Chọn một giải để xem biểu đồ vũ khí.", self._app_text(app_b))
        cases_verified += 1

        # Single tournament with unknown-only kills has kill_share=None -> no empty chart.
        app_b.selectbox(key="tournament_id").set_value("tour_beta").run()
        beta_text = self._app_text(app_b)
        self.assertNotIn("Chọn một giải để xem biểu đồ vũ khí.", beta_text)
        self.assertEqual(len(app_b.get("plotly_chart")), 0)
        cases_verified += 1

        # Switching to tour_alpha (known AK kill) renders exactly 1 chart.
        app_b.selectbox(key="tournament_id").set_value("tour_alpha").run()
        self.assertEqual(len(app_b.get("plotly_chart")), 1)

        type(self)._evidence["ac1_cr012_01_chart_cases_verified"] = cases_verified

    def test_ac1_cr012_02_filtered_and_comparison_coverage_and_zero_denominators(self):
        # Independent data + UI verification for CR-012-02 (docs/product/analytics.md:3-5, AC1):
        # filtered N, eligible n, excluded counts by reason, unknown counts, missing rates,
        # comparison coverage per side/cohort, and "thiếu dữ liệu" whenever denominator is 0.
        self._publish("S-cr02-rich", *_rich_tournament_snapshot_matches(linked=True))
        data = self._load_tournaments()
        fields = (
            "match_count",
            "eligible_count",
            "roster_invalid_count",
            "roster_missing_rate",
            "hits",
            "unknown_hits",
            "hits_missing_rate",
            "kills",
            "unknown_kills",
            "kills_missing_rate",
        )

        def _vals(row):
            return tuple(row[k] for k in fields)

        # Filtered coverage across multi-shard cupA and three distinct zero-denominator cases.
        self.assertEqual(
            _vals(tournament.coverage(data, Filters(tournament_id="cupA"))),
            (5, 4, 1, Decimal("0.2"), 5, 1, Decimal("0.2"), 3, 1, Decimal(1) / 3),
        )
        self.assertEqual(
            _vals(
                tournament.coverage(
                    data, Filters(tournament_id="cupA", map="Erangel_Main", mode="squad-fpp")
                )
            ),
            (4, 3, 1, Decimal("0.25"), 5, 1, Decimal("0.2"), 3, 1, Decimal(1) / 3),
        )
        # Zero-denominator 1: eligible match with 0 hits and 0 kills (real 0 counts, None rates).
        self.assertEqual(
            _vals(tournament.coverage(data, Filters(match=("tournament", "m4")))),
            (1, 1, 0, Decimal(0), 0, 0, None, 0, 0, None),
        )
        # Zero-denominator 2: roster-invalid-only match (eligible=0 -> weapon stats all None).
        self.assertEqual(
            _vals(tournament.coverage(data, Filters(match=("tournament", "m3")))),
            (1, 0, 1, Decimal(1), None, None, None, None, None, None),
        )
        # Zero-denominator 3: empty filtered selection (N=0 -> all rates & weapon stats None).
        self.assertEqual(
            _vals(tournament.coverage(data, Filters(tournament_id="cupA", map="Sanhok_Main"))),
            (0, 0, 0, None, None, None, None, None, None, None),
        )

        with self.assertRaises(ValueError):
            tournament.compare_coverage(data, "cupA", "cupA")

        cmp_cov = tournament.compare_coverage(data, "cupA", "cupB")
        self.assertIsNone(cmp_cov.reason)
        self.assertEqual(
            [(r["map"], r["mode"], r["tournament_id"], _vals(r)) for r in cmp_cov.rows],
            [
                ("Erangel_Main", "squad-fpp", "cupA", (4, 3, 1, Decimal("0.25"), 5, 1, Decimal("0.2"), 3, 1, Decimal(1) / 3)),
                ("Erangel_Main", "squad-fpp", "cupB", (1, 1, 0, Decimal(0), 1, 0, Decimal(0), 1, 0, Decimal(0))),
                ("Miramar_Main", "duo-fpp", "cupA", (1, 1, 0, Decimal(0), 0, 0, None, 0, 0, None)),
                ("Miramar_Main", "duo-fpp", "cupB", (1, 1, 0, Decimal(0), 2, 0, Decimal(0), 2, 0, Decimal(0))),
                ("Sanhok_Main", "squad-fpp", "cupA", (0, 0, 0, None, None, None, None, None, None, None)),
                ("Sanhok_Main", "squad-fpp", "cupB", (1, 1, 0, Decimal(0), 0, 0, None, 0, 0, None)),
                ("unknown", "squad-fpp", "cupA", (0, 0, 0, None, None, None, None, None, None, None)),
                ("unknown", "squad-fpp", "cupB", (1, 1, 0, Decimal(0), 0, 0, None, 0, 0, None)),
            ],
        )

        # UI verification of comparison coverage table (4 cohorts x 2 sides) & zero denominators.
        app = self._run_app("Giải đấu")
        cov_cols = [
            "Map",
            "Mode",
            "Giải",
            "N trận",
            "Đủ điều kiện",
            "Loại vì roster",
            "Tỷ lệ thiếu roster",
            "Hit",
            "Hit unknown",
            "Tỷ lệ hit thiếu vũ khí",
            "Kill",
            "Kill unknown",
            "Tỷ lệ kill thiếu vũ khí",
        ]
        cov_df = self._dataframe_with(app, "Tỷ lệ thiếu roster")
        self.assertEqual(
            cov_df[cov_cols].values.tolist(),
            [
                ["Erangel_Main", "squad-fpp", "cupA", "4", "3", "1", "0.25", "5", "1", "0.2", "3", "1", "0.333"],
                ["Erangel_Main", "squad-fpp", "cupB", "1", "1", "0", "0", "1", "0", "0", "1", "0", "0"],
                ["Miramar_Main", "duo-fpp", "cupA", "1", "1", "0", "0", "0", "0", "thiếu dữ liệu", "0", "0", "thiếu dữ liệu"],
                ["Miramar_Main", "duo-fpp", "cupB", "1", "1", "0", "0", "2", "0", "0", "2", "0", "0"],
                ["Sanhok_Main", "squad-fpp", "cupA", "0", "0", "0", "thiếu dữ liệu", "thiếu dữ liệu", "thiếu dữ liệu", "thiếu dữ liệu", "thiếu dữ liệu", "thiếu dữ liệu", "thiếu dữ liệu"],
                ["Sanhok_Main", "squad-fpp", "cupB", "1", "1", "0", "0", "0", "0", "thiếu dữ liệu", "0", "0", "thiếu dữ liệu"],
                ["unknown", "squad-fpp", "cupA", "0", "0", "0", "thiếu dữ liệu", "thiếu dữ liệu", "thiếu dữ liệu", "thiếu dữ liệu", "thiếu dữ liệu", "thiếu dữ liệu", "thiếu dữ liệu"],
                ["unknown", "squad-fpp", "cupB", "1", "1", "0", "0", "0", "0", "thiếu dữ liệu", "0", "0", "thiếu dữ liệu"],
            ],
        )

        # UI filtered coverage: non-zero denominator.
        app.selectbox(key="tournament_id").set_value("cupA").run()
        app.selectbox(key="tournament_map").set_value("Erangel_Main").run()
        app.selectbox(key="tournament_mode").set_value("squad-fpp").run()
        erangel_txt = self._app_text(app)
        self.assertIn(
            "N = 4 trận · đủ điều kiện 3 · loại vì roster 1 · tỷ lệ thiếu roster 1/4 = 0.25",
            erangel_txt,
        )
        self.assertIn(
            "Hit của trận đủ điều kiện: 5 · unknown 1 · tỷ lệ thiếu vũ khí 1/5 = 0.2",
            erangel_txt,
        )
        self.assertIn(
            "Kill của trận đủ điều kiện: 3 · unknown 1 · tỷ lệ thiếu vũ khí 1/3 = 0.333",
            erangel_txt,
        )

        # UI zero-denominator 1: eligible match m4 with 0 hits/kills -> "0" count, "thiếu dữ liệu" rate.
        app.selectbox(key="tournament_mode").set_value(match_pages.ALL).run()
        app.selectbox(key="tournament_map").set_value("Miramar_Main").run()
        zero_weapon_txt = self._app_text(app)
        self.assertIn(
            "N = 1 trận · đủ điều kiện 1 · loại vì roster 0 · tỷ lệ thiếu roster 0/1 = 0",
            zero_weapon_txt,
        )
        self.assertIn(
            "Hit của trận đủ điều kiện: 0 · unknown 0 · tỷ lệ thiếu vũ khí thiếu dữ liệu",
            zero_weapon_txt,
        )
        self.assertIn(
            "Kill của trận đủ điều kiện: 0 · unknown 0 · tỷ lệ thiếu vũ khí thiếu dữ liệu",
            zero_weapon_txt,
        )
        self.assertEqual(len(app.get("plotly_chart")), 0)

        # UI zero-denominator 2: empty filtered slice (cupA on Sanhok_Main -> N=0).
        app.selectbox(key="tournament_map").set_value("Sanhok_Main").run()
        empty_txt = self._app_text(app)
        self.assertIn(
            "N = 0 trận · đủ điều kiện 0 · loại vì roster 0 · tỷ lệ thiếu roster thiếu dữ liệu",
            empty_txt,
        )
        self.assertIn(
            "Hit của trận đủ điều kiện: thiếu dữ liệu · unknown thiếu dữ liệu · tỷ lệ thiếu vũ khí thiếu dữ liệu",
            empty_txt,
        )
        self.assertIn(
            "Kill của trận đủ điều kiện: thiếu dữ liệu · unknown thiếu dữ liệu · tỷ lệ thiếu vũ khí thiếu dữ liệu",
            empty_txt,
        )

        # UI zero-denominator 3: roster-invalid-only match m3 (eligible=0).
        app.selectbox(key="tournament_map").set_value(match_pages.ALL).run()
        app.selectbox(key="tournament_match").set_value(("tournament", "m3")).run()
        invalid_txt = self._app_text(app)
        self.assertIn(
            "N = 1 trận · đủ điều kiện 0 · loại vì roster 1 · tỷ lệ thiếu roster 1/1 = 1",
            invalid_txt,
        )
        self.assertIn(
            "Hit của trận đủ điều kiện: thiếu dữ liệu · unknown thiếu dữ liệu · tỷ lệ thiếu vũ khí thiếu dữ liệu",
            invalid_txt,
        )
        self.assertIn(
            "Kill của trận đủ điều kiện: thiếu dữ liệu · unknown thiếu dữ liệu · tỷ lệ thiếu vũ khí thiếu dữ liệu",
            invalid_txt,
        )

        # Independent CR-012-02 counterexample: N=3 (2 eligible, 1 roster_invalid carrying
        # weapon facts that MUST be excluded), roster missing rate 1/3, weapon kill missing rate 1/2.
        self._publish(
            "S-cr02-exact",
            _tourney_match(
                "c1",
                "tour_cov",
                (
                    Contribution("1", "weapon_hits", "AK", 2, Decimal(20), "[0,10)"),
                    Contribution("1", "weapon_hits", "unknown", 2, Decimal(0), "*"),
                    Contribution("1", "weapon_kills", "AK", 1, None, "[0,10)"),
                    Contribution("1", "weapon_kills", "unknown", 1, None, "*"),
                ),
                created_at="2026-12-01T00:00:00Z",
                teams=(Team("1", 1),),
            ),
            _tourney_match(
                "c2",
                "tour_cov",
                created_at="2026-12-02T00:00:00Z",
                teams=(Team("1", 1),),
            ),
            _tourney_match(
                "c3",
                "tour_cov",
                (
                    Contribution("1", "weapon_hits", "AK", 9, Decimal(90), "[0,10)"),
                    Contribution("1", "weapon_kills", "AK", 5, None, "[0,10)"),
                ),
                created_at=None,
                roster_valid=False,
                teams=(Team("1", 2),),
            ),
            _tourney_match(
                "c4",
                "tour_peer",
                (
                    Contribution("1", "weapon_hits", "M4", 1, Decimal(15), "[0,10)"),
                    Contribution("1", "weapon_kills", "M4", 1, None, "[0,10)"),
                ),
                created_at="2026-12-01T00:00:00Z",
                teams=(Team("1", 1),),
            ),
        )
        app2 = self._run_app("Giải đấu")
        app2.selectbox(key="tournament_id").set_value("tour_cov").run()
        exact_txt = self._app_text(app2)
        self.assertIn(
            "N = 3 trận · đủ điều kiện 2 · loại vì roster 1 · tỷ lệ thiếu roster 1/3 = 0.333",
            exact_txt,
        )
        self.assertIn(
            "Hit của trận đủ điều kiện: 4 · unknown 2 · tỷ lệ thiếu vũ khí 2/4 = 0.5",
            exact_txt,
        )
        self.assertIn(
            "Kill của trận đủ điều kiện: 2 · unknown 1 · tỷ lệ thiếu vũ khí 1/2 = 0.5",
            exact_txt,
        )
        self.assertEqual(len(app2.get("plotly_chart")), 1)

        cov_df2 = self._dataframe_with(app2, "Tỷ lệ thiếu roster")
        self.assertEqual(
            cov_df2[cov_cols].values.tolist(),
            [
                ["Erangel_Main", "squad-fpp", "tour_cov", "3", "2", "1", "0.333", "4", "2", "0.5", "2", "1", "0.5"],
                ["Erangel_Main", "squad-fpp", "tour_peer", "1", "1", "0", "0", "1", "0", "0", "1", "0", "0"],
            ],
        )

        # Selecting a team hides weapon coverage summary (weapons cannot be split by team).
        app2.selectbox(key="tournament_match").set_value(("tournament", "c1")).run()
        app2.selectbox(key="tournament_team").set_value("1").run()
        team_txt = self._app_text(app2)
        self.assertIn(
            "N = 1 trận · đủ điều kiện 1 · loại vì roster 0 · tỷ lệ thiếu roster 0/1 = 0",
            team_txt,
        )
        self.assertIn("Số liệu vũ khí không tách được theo đội.", team_txt)
        self.assertNotIn("Hit của trận đủ điều kiện:", team_txt)
        self.assertNotIn("Kill của trận đủ điều kiện:", team_txt)

        cls = type(self)
        cls._evidence["ac1_cr012_02_coverage_cohorts_verified"] = len(
            {(r["map"], r["mode"]) for r in cmp_cov.rows}
        )
        cls._evidence["ac1_cr012_02_zero_denominators_verified"] = 3
        cls._evidence["ac1_cr012_02_invalid_roster_weapons_excluded"] = True

    # AC2

    def test_ac2_lost_links_every_filter_unsupported_steam_labelled_and_ranked_separate(self):
        # Before any snapshot: unsupported with no_snapshot, Ranked still separated.
        empty = self._load_tournaments()
        self.assertEqual(empty.reason, "no_snapshot")
        self.assertEqual(
            [(r["source"], r["status"], r["match_count"], r["reason"]) for r in tournament.source_status(empty)],
            [
                ("tournament", "unsupported", 0, "no_snapshot"),
                ("steam", "unsupported", 0, "no_match"),
                ("ranked", "unsupported", None, "ranked_unverified"),
            ],
        )

        # Publish linked tournaments + Steam match + Steam live simulation.
        self._publish("S-linked", *_rich_tournament_snapshot_matches(linked=True))
        steam_fix = _SimFixture(
            self.root, "m_steam_live", _f012_telemetry(), _f012_rosters(), simulation_id=SIM_A
        )
        self._ingest_sim("sim_ac2", steam_fix, 0, 1, 2)

        filter_matrix = (
            Filters(),
            Filters(tournament_id="cupA"),
            Filters(map="Erangel_Main"),
            Filters(mode="squad-fpp"),
            Filters(date_from=date(2026, 12, 1)),
            Filters(date_to=date(2026, 12, 2)),
            Filters(match=("tournament", "m1")),
            Filters(match=("tournament", "m1"), team_id="1"),
        )
        before_data = self._load_tournaments()
        for flt in filter_matrix:
            self.assertGreater(len(tournament.list_matches(before_data, flt).rows), 0)

        # Render Tournament page with active filters before links are lost.
        app = self._run_app("Giải đấu")
        app.selectbox(key="tournament_id").set_value("cupA").run()
        app.selectbox(key="tournament_map").set_value("Erangel_Main").run()
        app.selectbox(key="tournament_mode").set_value("squad-fpp").run()
        app.selectbox(key="tournament_match").set_value(("tournament", "m1")).run()
        app.selectbox(key="tournament_team").set_value("1").run()
        before_text = self._app_text(app)
        self.assertIn("N = 1 trận", before_text)
        self.assertIn(tournament.player_alias("tournament", "account.secret_alpha"), before_text)
        self.assertNotIn("account.secret_alpha", before_text)

        # Now lose all tournament links in a new snapshot while Steam remains available.
        self._publish("S-unlinked", *_rich_tournament_snapshot_matches(linked=False))
        after_data = self._load_tournaments()
        self.assertEqual((after_data.reason, after_data.unlinked_count, after_data.steam_count), ("no_verified_link", 10, 1))
        self.assertEqual(
            [(r["source"], r["status"], r["match_count"], r["reason"]) for r in tournament.source_status(after_data)],
            [
                ("tournament", "unsupported", 0, "no_verified_link"),
                ("steam", "available", 1, None),
                ("ranked", "unsupported", None, "ranked_unverified"),
            ],
        )

        # Compare EVERY filter when tournament links are lost: all report no_verified_link & empty rows.
        empty_cov = {
            "match_count": 0,
            "eligible_count": 0,
            "roster_invalid_count": 0,
            "roster_missing_rate": None,
            "hits": None,
            "unknown_hits": None,
            "hits_missing_rate": None,
            "kills": None,
            "unknown_kills": None,
            "kills_missing_rate": None,
        }
        for flt in filter_matrix:
            for fn in (tournament.list_matches, tournament.list_teams, tournament.list_players, tournament.list_weapons):
                self.assertEqual(fn(after_data, flt), Section(reason="no_verified_link"))
            self.assertEqual(tournament.missing_players(after_data, flt), 0)
            self.assertEqual(tournament.coverage(after_data, flt), empty_cov)
            self.assertEqual(
                tournament.compare_tournaments(after_data, "cupA", "cupB", flt),
                Section(reason="no_verified_link"),
            )
            self.assertEqual(
                tournament.compare_coverage(after_data, "cupA", "cupB", flt),
                Section(reason="no_verified_link"),
            )

        # Re-run the SAME filtered UI session after links are lost: must not crash or leak old data.
        app.run()
        after_text = self._app_text(app)
        self.assertIn("unsupported", after_text)
        self.assertIn("10 trận nguồn giải chưa có liên kết", after_text)
        self.assertIn("ranked", after_text)
        self.assertNotIn("cupA", after_text)
        self.assertNotIn("cupB", after_text)

        # Switch to Live area: Steam simulation still plays with explicit simulation + Steam label.
        app.radio(key="match_area").set_value("Trận mô phỏng").run()
        live_text = self._app_text(app)
        self.assertIn("MÔ PHỎNG", live_text)
        self.assertIn("phát lại trận Steam", live_text)
        metrics = {m.label: m.value for m in app.metric}
        self.assertEqual((metrics["Clock"], metrics["Người còn sống"], metrics["Đội còn sống"]), ("0:30", "2", "2"))

        cls = type(self)
        cls._evidence["ac2_lost_link_filters_verified"] = len(filter_matrix)
        cls._evidence["ac2_ranked_separated"] = True
        cls._evidence["ac2_steam_sim_labelled"] = True

    # AC3

    def test_ac3_hand_calculated_two_session_timelines_ties_and_isolation(self):
        rosters = [
            {
                "id": "r1",
                "team_id": 1,
                "rank": 1,
                "participants": [
                    {"id": "p1a", "account_id": "account.two_t1a"},
                    {"id": "p1b", "account_id": "account.two_t1b"},
                ],
            },
            {
                "id": "r2",
                "team_id": 2,
                "rank": 2,
                "participants": [{"id": "p2a", "account_id": "account.two_t2a"}],
            },
            {
                "id": "r3",
                "team_id": 3,
                "rank": 3,
                "participants": [{"id": "p3a", "account_id": "account.two_t3a"}],
            },
        ]
        telemetry = [
            _ev("LogMatchStart", 0),
            _ev("LogPhaseChange", 10, phase=1),
            _hit_ev(25, 1, "account.two_t1a", 2, "account.two_t2a", damage=40),
            _hit_ev(40, 2, "account.two_t2a", 3, "account.two_t3a", damage=40),
            _kill_ev(70, 1, "account.two_t1a", 2, "account.two_t2a"),
            _hit_ev(70, 3, "account.two_t3a", 1, "account.two_t1a", damage=55),
            _kill_ev(70, 3, "account.two_t3a", 1, "account.two_t1a"),
            _ev("LogPhaseChange", 125, phase=2),
            _ev("LogMatchEnd", 130),
        ]
        fix_a = _SimFixture(self.root, "m_two", telemetry, rosters, simulation_id=SIM_A, playback_speed=5.0)
        fix_b = _SimFixture(self.root, "m_two", telemetry, rosters, simulation_id=SIM_B, playback_speed=10.0)
        key_a = (SIM_A, "steam", "m_two")
        key_b = (SIM_B, "steam", "m_two")

        poller = live.Poller()
        self.assertEqual(poller.poll().sessions, ())

        # Step 1: SIM_A reaches t=25s; SIM_B reaches t=70s with out-of-order equal-timestamp kills (6 before 4).
        self._ingest_sim("sim_two_a", fix_a, 0, 1, 2)
        self._ingest_sim("sim_two_b", fix_b, 0, 1, 2, 3, 6, 4, 5)

        poll_a = poller.poll(key_a)
        poll_b = poller.poll(key_b)
        poll_a_again = poller.poll(key_a)
        self.assertFalse(poll_a.stale or poll_b.stale or poll_a_again.stale)
        self.assertEqual([len(p.sessions) for p in (poll_a, poll_b, poll_a_again)], [2, 2, 2])

        # Verify strict session isolation across all views.
        for poll, expected_key in ((poll_a, key_a), (poll_b, key_b), (poll_a_again, key_a)):
            all_rows = (poll.detail.session, *poll.detail.teams, *poll.detail.feed, *poll.detail.windows)
            self.assertEqual({live.session_key(r) for r in all_rows}, {expected_key})

        # Hand-calculated oracle for SIM_A at t=25s.
        da = poll_a_again.detail
        self.assertEqual(
            tuple(da.session[k] for k in ("elapsed_s", "phase", "alive", "alive_teams", "hits", "kills", "damage", "window_s", "window_hits", "playback_speed", "status")),
            (Decimal(25), "1", 4, 3, 1, 0, Decimal(40), Decimal(25), 1, 5.0, "open"),
        )
        self.assertEqual(da.feed, ())
        self.assertEqual(
            [(r["place"], r["team_id"], r["kills"], r["damage"], r["hits"]) for r in da.teams],
            [(1, "1", 0, Decimal(40), 1), (2, "2", 0, Decimal(0), 0), (2, "3", 0, Decimal(0), 0)],
        )
        self.assertEqual(
            [(r["window_index"], r["window_start_s"], r["phase"], r["events"], r["hits"], r["kills"], r["damage"])
             for r in live.view_session(da, phase="1").windows],
            [(0, 0, "1", 2, 1, 0, Decimal(40))],
        )

        # Hand-calculated oracle for SIM_B at t=70s: multi-player team 1 survives (p1b alive),
        # kills at identical t=70s ordered by event_index (4 before 6), leaderboard kills-then-damage.
        db = poll_b.detail
        self.assertEqual(
            tuple(db.session[k] for k in ("elapsed_s", "phase", "alive", "alive_teams", "hits", "kills", "damage", "window_s", "window_hits", "playback_speed", "status")),
            (Decimal(70), "1", 2, 2, 3, 2, Decimal(135), Decimal(10), 1, 10.0, "open"),
        )
        self.assertEqual(
            [(r["elapsed_s"], r["event_index"], r["killer_team"], r["victim_team"]) for r in db.feed],
            [(Decimal(70), 4, "1", "2"), (Decimal(70), 6, "3", "1")],
        )
        self.assertEqual(
            [(r["place"], r["team_id"], r["kills"], r["damage"], r["hits"]) for r in db.teams],
            [(1, "3", 1, Decimal(55), 1), (2, "1", 1, Decimal(40), 1), (3, "2", 0, Decimal(40), 1)],
        )
        self.assertEqual(
            [(r["window_index"], r["window_start_s"], r["hits"], r["kills"], r["damage"])
             for r in live.view_session(db, phase="1").windows],
            [(0, 0, 2, 0, Decimal(80)), (1, 60, 1, 2, Decimal(55))],
        )

        # Step 2: Advance SIM_A to t=40s -> Team 1 & Team 2 tie for place 1, Team 3 is place 3 (1, 1, 3).
        self._ingest_sim("sim_two_a", fix_a, 3)
        da_tie = poller.poll(key_a).detail
        self.assertEqual(
            [(r["place"], r["team_id"], r["kills"], r["damage"]) for r in da_tie.teams],
            [(1, "1", 0, Decimal(40)), (1, "2", 0, Decimal(40)), (3, "3", 0, Decimal(0))],
        )
        # Filtering by team_id keeps whole-match place (3, not renumbered to 1).
        t3_view = live.view_session(da_tie, team_id="3")
        self.assertEqual([(r["place"], r["team_id"]) for r in t3_view.teams], [(3, "3")])

        # Step 3: Complete SIM_B through phase 2 & MatchEnd; SIM_A remains at t=40s.
        self._ingest_sim("sim_two_b", fix_b, 7, 8, controls=True)
        db_done = poller.poll(key_b).detail
        self.assertEqual(
            (db_done.session["status"], db_done.session["elapsed_s"], db_done.session["phase"], live.phases_of(db_done)),
            ("complete", Decimal(130), "2", ["1", "unknown", "2"]),
        )
        self.assertEqual(poller.poll(key_a).detail.session["elapsed_s"], Decimal(40))

        cls = type(self)
        cls._evidence["ac3_two_sessions_isolated"] = True
        cls._evidence["ac3_tie_places_verified"] = True

    def test_ac3_alive_counterexamples_waiting_and_stale_disconnect(self):
        # Counterexample 1: died_twice -> alive & alive_teams must be None with alive_reason="died_twice".
        twice_tel = [
            _ev("LogMatchStart", 0),
            _ev("LogPhaseChange", 10, phase=1),
            _kill_ev(40, 1, "account.f012_t1", 2, "account.f012_t2"),
            _kill_ev(70, 1, "account.f012_t1", 2, "account.f012_t2"),
        ]
        fix_twice = _SimFixture(
            self.root, "m_twice", twice_tel, _f012_rosters(), simulation_id=SIM_A
        )
        self._ingest_sim("sim_twice", fix_twice, 0, 1, 2, 3)

        # Counterexample 2: roster_valid=False -> alive, alive_teams, hits, kills, damage all None.
        bad_roster = StreamSession(
            shard="steam",
            match_id="m_noroster",
            revision=_rev("c"),
            status="open",
            events=(StreamEvent(0, "LogMatchStart", _utc("2026-12-01", 0), "d0"),),
            contributions=(WindowContribution(0, "unknown", "events", "LogMatchStart", 1),),
            simulation_id=SIM_B,
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            roster_valid=False,
            start_at=_utc("2026-12-01", 0),
            alive=None,
            alive_teams=None,
            alive_reason="roster_invalid",
            playback_speed=5.0,
        )
        # Counterexample 3: empty/waiting session (event_count == 0).
        waiting = StreamSession(
            shard="steam",
            match_id="m_wait",
            revision=_rev("d"),
            status="open",
            events=(),
            contributions=(),
            simulation_id=SIM_C,
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            roster_valid=True,
            start_at=None,
            alive=2,
            alive_teams=2,
            playback_speed=5.0,
        )
        write_sessions(self.conn, [bad_roster, waiting], baseline_min_matches=1)

        _, d_twice = live.load_live(self.conn, (SIM_A, "steam", "m_twice"))
        self.assertEqual(
            (d_twice.session["alive"], d_twice.session["alive_teams"], d_twice.session["alive_reason"]),
            (None, None, "died_twice"),
        )
        _, d_bad = live.load_live(self.conn, (SIM_B, "steam", "m_noroster"))
        self.assertEqual(
            (
                d_bad.session["alive"],
                d_bad.session["alive_teams"],
                d_bad.session["alive_reason"],
                d_bad.session["hits"],
                d_bad.session["kills"],
                d_bad.session["damage"],
            ),
            (None, None, "roster_invalid", None, None, None),
        )
        _, d_wait = live.load_live(self.conn, (SIM_C, "steam", "m_wait"))
        self.assertTrue(live.is_waiting(d_wait.session))

        # Disconnect / stale & recovery with Poller (no cross-session leakage on unpolled key).
        times = [datetime(2026, 12, 29, 1, 0, s, tzinfo=timezone.utc) for s in range(4)]
        broken = []

        def _open():
            if broken:
                raise psycopg.OperationalError("host=db.internal password=leak_me_not")
            return open_reader()

        poller = live.Poller(_open, iter(times).__next__)
        key_twice = (SIM_A, "steam", "m_twice")
        key_unpolled = (SIM_D, "steam", "m_missing")
        ok = poller.poll(key_twice)
        self.assertFalse(ok.stale)

        broken.append(True)
        stale_same = poller.poll(key_twice)
        self.assertEqual(
            (stale_same.stale, stale_same.error, stale_same.read_at, stale_same.detail),
            (True, "disconnected", times[0], ok.detail),
        )
        stale_other = poller.poll(key_unpolled)
        self.assertEqual((stale_other.stale, stale_other.detail, stale_other.error), (True, None, "disconnected"))

        broken.clear()
        recovered = poller.poll(key_twice)
        self.assertEqual((recovered.stale, recovered.error, recovered.read_at), (False, None, times[1]))

        # UI verifies died_twice renders "thiếu dữ liệu" (not 0) and waiting shows "Đang chờ event."
        app = self._run_app("Trận mô phỏng")
        app.selectbox(key="live_simulation").set_value(SIM_A).run()
        metrics_twice = {m.label: m.value for m in app.metric}
        self.assertEqual((metrics_twice["Người còn sống"], metrics_twice["Đội còn sống"]), ("thiếu dữ liệu", "thiếu dữ liệu"))
        self.assertIn("luật hồi sinh", self._app_text(app))

        app.selectbox(key="live_simulation").set_value(SIM_C).run()
        self.assertIn("Đang chờ event.", self._app_text(app))

        cls = type(self)
        cls._evidence["ac3_alive_counterexamples_verified"] = 3
        cls._evidence["ac3_stale_disconnect_recovered"] = True

    # AC4

    def test_ac4_f012_baseline_anti_leakage_cutoff_pinning_and_identity(self):
        fix_nocut = _SimFixture(self.root, "m9", _f012_telemetry(), _f012_rosters(), simulation_id=SIM_A)
        # 1. Start session BEFORE any snapshot -> pinned to no_cutoff.
        self._ingest_sim("sim_nocut", fix_nocut, 0, 1, 2, minimum=1)
        _, d_nocut = live.load_live(self.conn, (SIM_A, "steam", "m9"))
        self.assertEqual(d_nocut.session["baseline_reason"], "no_cutoff")
        for row in live.compare(d_nocut):
            self.assertEqual((row["baseline"], row["difference"], row["reason"]), (None, None, "no_cutoff"))

        # 2. Publish S1 with F012 + anti-leakage traps:
        #    - past_1: ended before m9, hit dmg 5 at t=30s (phase_s=20) AND late hit 99 at t=80s -> ONLY 5 counts!
        #    - past_zero: ended before m9, observed through phase 1 [10, 90], 0 hits/damage -> true zero INCLUDED!
        #    - past_short: phase 1 [10, 25] (len 15 < 20) -> EXCLUDED.
        #    - overlap: started before m9, ended AFTER m9 start -> EXCLUDED.
        #    - future_after: F012 future match (damage 50) -> EXCLUDED.
        #    - m9 itself in history (damage 100) -> EXCLUDED.
        #    - diff_map / diff_mode -> EXCLUDED.
        day_before = {"start_at": "2026-11-30T00:00:00Z", "end_at": "2026-11-30T00:01:30Z"}
        self._publish(
            "S1",
            _past_match("past_1", damage=5, late_damage=99, **day_before),
            _past_match("past_zero", damage=0, **day_before),
            _past_match("past_short", damage=77, phase_begin=10, phase_end=25, hit_s=20, **day_before),
            _past_match("overlap", damage=500, start_at="2026-11-30T23:59:30Z", end_at="2026-12-01T00:00:30Z"),
            _past_match("future_after", damage=50, start_at="2026-12-03T00:00:00Z", end_at="2026-12-03T00:01:30Z"),
            _past_match("m9", damage=100, **day_before),
            _past_match("diff_map", damage=88, map_name="Miramar_Main", **day_before),
            _past_match("diff_mode", damage=66, mode="duo-fpp", **day_before),
        )

        # SIM_B (minimum=2): eligible={past_1, past_zero} -> N=2, mean dmg=2.5, delta=7.5.
        fix_b = _SimFixture(self.root, "m9", _f012_telemetry(), _f012_rosters(), simulation_id=SIM_B)
        fix_c = _SimFixture(self.root, "m9", _f012_telemetry(), _f012_rosters(), simulation_id=SIM_C)
        self._ingest_sim("sim_ac4_b", fix_b, 0, 1, 2, minimum=2)
        self._ingest_sim("sim_ac4_c", fix_c, 0, 1, 2, minimum=3)

        _, d_ok = live.load_live(self.conn, (SIM_B, "steam", "m9"))
        _, d_low_n = live.load_live(self.conn, (SIM_C, "steam", "m9"))

        def _row(detail, metric, **kwargs):
            return next(r for r in live.compare(detail, **kwargs) if r["metric"] == metric)

        dmg = _row(d_ok, "damage")
        self.assertEqual(
            (dmg["current"], dmg["baseline"], dmg["difference"], dmg["n"], dmg["reason"]),
            (Decimal(10), Decimal("2.5"), Decimal("7.5"), 2, None),
        )
        hits = _row(d_ok, "hits")
        self.assertEqual(
            (hits["current"], hits["baseline"], hits["difference"], hits["n"], hits["reason"]),
            (1, Decimal("0.5"), Decimal("0.5"), 2, None),
        )
        rate = _row(d_ok, "window_hits_per_minute")
        self.assertEqual(
            (rate["current"], rate["baseline"], rate["difference"], rate["n"], rate["reason"]),
            (Decimal(2), Decimal(1), Decimal(1), 2, None),
        )

        # Insufficient N hides baseline & delta while preserving current & N.
        low = _row(d_low_n, "damage")
        self.assertEqual(
            (low["current"], low["baseline"], low["difference"], low["n"], low["reason"]),
            (Decimal(10), None, None, 2, "insufficient_sample"),
        )

        # Team filter without verified organization_key hides baseline & delta (identity_unverified).
        team_cmp = _row(d_ok, "damage", team_id="1")
        self.assertEqual(
            (team_cmp["current"], team_cmp["baseline"], team_cmp["difference"], team_cmp["n"], team_cmp["reason"]),
            (Decimal(10), None, None, 0, "identity_unverified"),
        )

        # Non-current phase hides baseline & delta (phase_not_current).
        wrong_phase = _row(d_ok, "damage", phase="unknown")
        self.assertEqual(
            (wrong_phase["current"], wrong_phase["baseline"], wrong_phase["difference"], wrong_phase["n"], wrong_phase["reason"]),
            (Decimal(10), None, None, 2, "phase_not_current"),
        )

        # 3. Cutoff pinning: publishing S2 with a new past match (damage 95) MUST NOT change SIM_B's baseline!
        self._publish(
            "S2",
            _past_match("past_1", damage=5, late_damage=99, **day_before),
            _past_match("past_zero", damage=0, **day_before),
            _past_match("past_new", damage=95, **day_before),
        )
        _, d_pinned = live.load_live(self.conn, (SIM_B, "steam", "m9"))
        self.assertEqual(d_pinned.session["baseline_snapshot_id"], "S1")
        self.assertEqual(
            (_row(d_pinned, "damage")["baseline"], _row(d_pinned, "damage")["n"]),
            (Decimal("2.5"), 2),
        )

        # 4. Definition mismatch hides baseline & delta.
        diff_def = StreamSession(
            shard="steam",
            match_id="m9",
            revision=_rev("e"),
            status="open",
            events=(
                StreamEvent(0, "LogMatchStart", _utc("2026-12-01", 0), "d0"),
                StreamEvent(1, "LogPhaseChange", _utc("2026-12-01", 10), "d1", "1"),
                StreamEvent(2, "LogPlayerTakeDamage", _utc("2026-12-01", 30), "d2", "1", "hit", "1", "2", Decimal(10)),
            ),
            contributions=(
                WindowContribution(0, "unknown", "events", "LogMatchStart", 1),
                WindowContribution(0, "1", "events", "other", 2),
                WindowContribution(0, "1", "hits", "1", 1, Decimal(10)),
            ),
            simulation_id=SIM_D,
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            roster_valid=True,
            start_at=_utc("2026-12-01", 0),
            teams=("1", "2"),
            alive=2,
            alive_teams=2,
            definition="other_definition_v99",
        )
        write_sessions(self.conn, [diff_def], baseline_min_matches=1)
        _, d_def = live.load_live(self.conn, (SIM_D, "steam", "m9"))
        self.assertEqual(
            (_row(d_def, "damage")["baseline"], _row(d_def, "damage")["difference"], _row(d_def, "damage")["reason"]),
            (None, None, "definition_mismatch"),
        )

        # 5. Window-only insufficient sample: past match has begin_s=0 so begin_s+phase_s=20 < window_s=30.
        self._publish(
            "S3",
            _past_match("past_early_phase", damage=6, phase_begin=0, phase_end=90, hit_s=15, **day_before),
        )
        fix_e = _SimFixture(self.root, "m9", _f012_telemetry(), _f012_rosters(), simulation_id=SIM_E)
        self._ingest_sim("sim_ac4_e", fix_e, 0, 1, 2, minimum=1)
        _, d_win = live.load_live(self.conn, (SIM_E, "steam", "m9"))
        self.assertEqual(
            (_row(d_win, "damage")["baseline"], _row(d_win, "damage")["difference"], _row(d_win, "damage")["reason"]),
            (Decimal(6), Decimal(4), None),
        )
        win_rate = _row(d_win, "window_hits_per_minute")
        self.assertEqual(
            (win_rate["current"], win_rate["baseline"], win_rate["difference"], win_rate["n"], win_rate["reason"]),
            (Decimal(2), None, None, 0, "insufficient_window_sample"),
        )

        cls = type(self)
        cls._evidence["ac4_f012_baseline_n"] = dmg["n"]
        cls._evidence["ac4_f012_baseline_damage"] = str(dmg["baseline"])
        cls._evidence["ac4_cutoff_pinned"] = True
        cls._evidence["ac4_identity_and_phase_hidden"] = True

    # Safety & Regression

    def test_safety_reader_rbac_canonical_invariance_and_ui_redaction(self):
        self._publish("S-safe", *_rich_tournament_snapshot_matches(linked=True))
        before_canonical = canonical_state(self.conn)

        # wwdm_reader must be strictly read-only across canonical and simulation schemas.
        reader = open_reader()
        self.addCleanup(reader.close)
        role_name = reader.execute("SELECT current_user").fetchone()[0]
        self.assertEqual(role_name, READER_ROLE)
        blocked_writes = 0
        for stmt in (
            "UPDATE serving.active_snapshot SET generation = 999",
            "DELETE FROM serving.coverage",
            "DELETE FROM simulation.sessions",
        ):
            with self.assertRaises(errors.InsufficientPrivilege):
                reader.execute(stmt)
            blocked_writes += 1

        # Missing WWDM_PG_DSN raises ServingError without crashing.
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("WWDM_PG_DSN", None)
            with self.assertRaises(ServingError):
                open_reader()

        # Run live simulation + render both dashboard areas + simulate broken DSN.
        fix = _SimFixture(self.root, "m_safe", _f012_telemetry(), _f012_rosters(), simulation_id=SIM_F)
        self._ingest_sim("sim_safe", fix, 0, 1, 2, 3, controls=True)

        app_t = self._run_app("Giải đấu")
        txt_t = self._app_text(app_t)
        self.assertNotIn("account.secret_alpha", txt_t)
        self.assertNotIn("account.secret_beta", txt_t)
        self.assertNotIn("PRIVATE_PLAYER_NAME", txt_t)

        app_l = self._run_app("Trận mô phỏng")
        txt_l = self._app_text(app_l)
        self.assertNotIn("account.f012_t1", txt_l)
        self.assertNotIn("PRIVATE_PLAYER_NAME", txt_l)

        broken_dsn = conninfo.make_conninfo(
            self.dsn, port=1, password="SUPER_SECRET_PASSWORD_123"
        )
        with mock.patch.dict(os.environ, {"WWDM_PG_DSN": broken_dsn}):
            app_l.run()
            stale_txt = self._app_text(app_l)
            self.assertIn("stale", stale_txt)
            self.assertNotIn("SUPER_SECRET_PASSWORD_123", stale_txt)
            self.assertIsNone(re.search(r"port=1\b", stale_txt))

        # Canonical state must remain 100% invariant after simulation & dashboard reads.
        self.assertEqual(canonical_state(self.conn), before_canonical)

        cls = type(self)
        cls._evidence["safety_reader_writes_blocked"] = blocked_writes
        cls._evidence["safety_canonical_invariant"] = True
        cls._evidence["safety_ui_redaction_verified"] = True


if __name__ == "__main__":
    unittest.main()
