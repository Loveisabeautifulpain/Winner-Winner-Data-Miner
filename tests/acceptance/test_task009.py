"""Independent acceptance test suite for WWDM TASK-009 (Kafka & Structured Streaming).

Expected outcomes derived from tasks/TASK-009.md, docs/architecture/streaming.md,
docs/architecture/data-model.md, docs/product/analytics.md, docs/testing/fixtures.md (F009),
and docs/testing/test-strategy.md. Uses synthetic offline fixtures only.
"""

import hashlib
import itertools
import json
import os
import random
import signal
import socket
import subprocess
import tempfile
import time
import unittest
from decimal import Decimal
from pathlib import Path

from pipelines.stream import (
    INCREMENTAL,
    NO_REVIVAL,
    SIMULATION,
    TOPICS,
    Ledger,
    StreamConfig,
    StreamError,
    open_ledger,
    run_stream,
)
from pipelines.stream.contract import Invalid
from pipelines.stream.envelope import decode

REPO_ROOT = Path(__file__).resolve().parents[2]
SIM_1 = "00000000-0000-4000-8000-00000000a001"
SIM_2 = "00000000-0000-4000-8000-00000000a002"
SIM_CR04_LOST = "00000000-0000-4000-8000-00000000c001"
SIM_CR04_VALID = "00000000-0000-4000-8000-00000000c002"

_OFFSET = itertools.count(1)
_UNSET = object()


def _utc(date_str, seconds, frac=""):
    minute, sec = divmod(seconds, 60)
    hour, minute = divmod(minute, 60)
    return f"{date_str}T{hour:02d}:{minute:02d}:{sec:02d}{frac}Z"


def _actor(team_id, account_id, x_cm=0):
    return {
        "teamId": team_id,
        "accountId": account_id,
        "location": {"x": x_cm, "y": 0, "z": 0},
    }


def _default_rosters():
    # Team 1: 1 player (qa_t1_p1), Team 2: 2 players (qa_t2_p1, qa_t2_p2).
    # Killing qa_t2_p1 leaves 2 alive players across 2 alive teams.
    return [
        {
            "id": "r1",
            "team_id": 1,
            "rank": 1,
            "participants": [{"id": "p1", "account_id": "account.qa_t1_p1", "survival": 90.0}],
        },
        {
            "id": "r2",
            "team_id": 2,
            "rank": 2,
            "participants": [
                {"id": "p2", "account_id": "account.qa_t2_p1", "survival": 70.0},
                {"id": "p3", "account_id": "account.qa_t2_p2", "survival": 90.0},
            ],
        },
    ]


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
    if rosters is None:
        rosters = _default_rosters()
    included = []
    for roster in rosters:
        refs = []
        for person in roster.get("participants", []):
            pid = person["id"]
            refs.append({"type": "participant", "id": pid})
            stats = {"name": "PRIVATE_PLAYER_NAME"}
            if "account_id" in person and person["account_id"] is not None:
                stats["playerId"] = person["account_id"]
            if "survival" in person and person["survival"] is not None:
                stats["timeSurvived"] = person["survival"]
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
                "matchType": match_type,
                "duration": duration,
                "shardId": shard,
            },
        },
        "included": included,
    }


def _f009_telemetry(date_str="2026-12-01", *, include_end=True, include_invalid=False):
    # F009: Start@0, Hit@60 (window 1), Hit@59 (window 0), Kill@70, End@90.
    p1 = _actor(1, "account.qa_t1_p1", 0)
    p2 = _actor(2, "account.qa_t2_p1", 3000)
    events = [
        {"_T": "LogMatchStart", "_D": _utc(date_str, 0)},
        {
            "_T": "LogPlayerTakeDamage",
            "_D": _utc(date_str, 60),
            "attacker": p1,
            "victim": p2,
            "damage": 10,
            "damageTypeCategory": "Damage_Gun",
            "damageCauserName": "WeapHK416_C",
        },
        {
            "_T": "LogPlayerTakeDamage",
            "_D": _utc(date_str, 59),
            "attacker": p1,
            "victim": p2,
            "damage": 10,
            "damageTypeCategory": "Damage_Gun",
            "damageCauserName": "WeapHK416_C",
        },
        {
            "_T": "LogPlayerKillV2",
            "_D": _utc(date_str, 70),
            "killer": p1,
            "victim": p2,
        },
    ]
    if include_end:
        events.append({"_T": "LogMatchEnd", "_D": _utc(date_str, 90)})
    if include_invalid:
        events.append(
            {
                "_T": "LogPlayerTakeDamage",
                "_D": None,
                "attacker": p1,
                "victim": p2,
                "damage": 10,
            }
        )
    return events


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
        "fetched_at": "2026-12-01T00:05:00Z",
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
        "manifest_sha256": hashlib.sha256(manifest_raw).hexdigest(),
    }


def _write_tournament_provenance(
    data_root, snapshot_id, run_id, tournament_id, shard, match_id, manifest_sha256
):
    root = Path(data_root)
    detail_doc = {
        "data": {
            "type": "tournament",
            "id": tournament_id,
            "relationships": {
                "matches": {"data": [{"type": "match", "id": match_id}]}
            },
        }
    }
    detail_raw = json.dumps(detail_doc, separators=(",", ":")).encode("utf-8")
    detail_dir = root / "bronze" / "tournaments" / "details" / tournament_id
    detail_dir.mkdir(parents=True, exist_ok=True)
    (detail_dir / f"{run_id}.json").write_bytes(detail_raw)
    sidecar = {
        "schema_version": 1,
        "run_id": run_id,
        "evidence": "mock",
        "fetched_at": "2026-12-01T01:00:00Z",
        "bytes": len(detail_raw),
        "sha256": hashlib.sha256(detail_raw).hexdigest(),
        "tournament_id": tournament_id,
        "match_keys": [{"shard": shard, "match_id": match_id}],
    }
    (detail_dir / f"{run_id}.manifest.json").write_bytes(
        (json.dumps(sidecar, separators=(",", ":")) + "\n").encode("utf-8")
    )
    source_line = {
        "shard": shard,
        "match_id": match_id,
        "run_id": run_id,
        "discovery_method": "tournament",
        "source_type": "tournament",
        "tournament_id": tournament_id,
        "discovered_at": "2026-12-01T01:00:00Z",
        "manifest_sha256": manifest_sha256,
        "match_path": f"bronze/matches/{shard}/{match_id}.json",
        "telemetry_path": f"bronze/telemetry/{shard}/{match_id}.json",
        "tournament_path": f"bronze/tournaments/details/{tournament_id}/{run_id}.json",
    }
    sources_path = root / "snapshots" / snapshot_id / "sources.jsonl"
    sources_path.parent.mkdir(parents=True, exist_ok=True)
    sources_path.write_bytes(
        (json.dumps(source_line, separators=(",", ":")) + "\n").encode("utf-8")
    )


def _write_frozen_manifest(manifest_dir, snapshot_id, entries):
    path = Path(manifest_dir) / f"{snapshot_id}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    doc = {"schema_version": 1, "snapshot_id": snapshot_id, "matches": entries}
    path.write_text(json.dumps(doc, separators=(",", ":")), encoding="utf-8")
    return path


def _tree_digests(root):
    base = Path(root)
    if not base.exists():
        return {}
    return {
        p.relative_to(base).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(base.rglob("*"))
        if p.is_file()
    }


def _dir_bytes(root):
    base = Path(root)
    if not base.exists():
        return 0
    return sum(p.stat().st_size for p in base.rglob("*") if p.is_file())


class _SyntheticStreamFixture:
    """Independent Bronze + envelope/control producer for offline ledger QA."""

    def __init__(
        self,
        root,
        match_id="m-qa",
        *,
        telemetry=None,
        match_doc=None,
        simulation_id=SIM_1,
        tournament_id=None,
        snapshot_id=None,
        write_manifest=True,
    ):
        self.root = Path(root)
        self.match_id = match_id
        self.simulation_id = simulation_id
        self.tournament_id = tournament_id
        self.shard = "tournament" if tournament_id else "steam"
        self.source_type = "tournament" if tournament_id else "steam"
        self.telemetry = _f009_telemetry() if telemetry is None else telemetry
        self.match_doc = (
            _make_match_doc(match_id, shard=self.shard)
            if match_doc is None
            else match_doc
        )
        self.digests = _write_bronze_pair(
            self.root / "data", self.shard, self.match_id, self.match_doc, self.telemetry
        )
        self.revision = self.digests["revision"]
        self.snapshot_id = snapshot_id or f"snap-{self.shard}-{self.match_id}"
        self.manifest_entry = {
            "shard": self.shard,
            "match_id": self.match_id,
            "source_type": self.source_type,
            "tournament_id": self.tournament_id,
            "match_sha256": self.digests["match_sha256"],
            "telemetry_sha256": self.digests["telemetry_sha256"],
        }
        (self.root / "manifests").mkdir(parents=True, exist_ok=True)
        if write_manifest:
            _write_frozen_manifest(
                self.root / "manifests", self.snapshot_id, [self.manifest_entry]
            )

    def key_bytes(self):
        return json.dumps(
            [self.simulation_id, self.shard, self.match_id], separators=(",", ":")
        ).encode("utf-8")

    def headers(self, *, snapshot_id=None, revision=None):
        return [
            ("snapshot_id", (snapshot_id or self.snapshot_id).encode("ascii")),
            ("revision", (revision or self.revision).encode("ascii")),
        ]

    def envelope(self, index, **overrides):
        raw = self.telemetry[index]
        live = self.simulation_id is None
        doc = {
            "schema_version": 1,
            "source_type": self.source_type,
            "shard": self.shard,
            "match_id": self.match_id,
            "tournament_id": self.tournament_id,
            "event_index": index,
            "event_id": json.dumps(
                [self.shard, self.match_id, index], separators=(",", ":")
            ),
            "event_type": raw["_T"],
            "payload": raw,
            "event_time": raw["_D"],
            "simulation_id": self.simulation_id,
            "simulation_time": None if live else "2026-12-29T00:00:00Z",
            "playback_speed": None if live else 30.0,
            "ingestion_time": "2026-12-29T00:00:00Z",
        }
        doc.update(overrides)
        return doc

    def control(self, control_type, *, indices=None, rejected_count=0, **overrides):
        if indices is None:
            indices = sorted(
                range(len(self.telemetry)),
                key=lambda i: (self.telemetry[i]["_D"], i),
            )
        digest_lines = "".join(
            json.dumps([self.shard, self.match_id, i], separators=(",", ":")) + "\n"
            for i in indices
        )
        doc = {
            "schema_version": 1,
            "control_type": control_type,
            "simulation_id": self.simulation_id,
            "shard": self.shard,
            "match_id": self.match_id,
            "truncated": all(self.telemetry[i]["_T"] != "LogMatchEnd" for i in indices),
            "expected_count": len(indices),
            "sent_count": len(indices),
            "rejected_count": rejected_count,
            "event_id_sha256": hashlib.sha256(digest_lines.encode("utf-8")).hexdigest(),
        }
        doc.update(overrides)
        return doc

    def row(self, doc, *, topic="qa.topic", partition=0, offset=None, key=None, value=_UNSET, headers=None):
        return {
            "topic": topic,
            "partition": partition,
            "offset": next(_OFFSET) if offset is None else offset,
            "key": self.key_bytes() if key is None else key,
            "value": (
                json.dumps(doc, separators=(",", ":")).encode("utf-8")
                if value is _UNSET
                else value
            ),
            "headers": self.headers() if headers is None else headers,
        }

    def event_rows(self, *indices, **row_kwargs):
        chosen = indices or tuple(range(len(self.telemetry)))
        return [self.row(self.envelope(i), **row_kwargs) for i in chosen]

    def control_rows(self, **row_kwargs):
        return [
            self.row(self.control(kind), **row_kwargs)
            for kind in ("MatchEnd", "StreamComplete")
        ]


class TestTask009OfflineLedgerAndContract(unittest.TestCase):
    """Targeted QA verification of AC1-4, CR-009-01..04, boundaries and safety."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.now = 2000.0

    def _open(self, name="ledger", mode=SIMULATION, **kwargs):
        defaults = {"grace_s": 15.0, "timeout_s": 120.0, "revival_rule": NO_REVIVAL}
        defaults.update(kwargs)
        ledger = Ledger(
            self.root / name / "ledger.db",
            mode,
            data_root=self.root / "data",
            manifest_dir=self.root / "manifests",
            clock=lambda: self.now,
            **defaults,
        )
        self.addCleanup(ledger.close)
        return ledger

    def test_ac1_missing_roster_and_cr009_04_metadata_isolation(self):
        # Independent CR-009-04 reproducer: same (shard, match_id, revision),
        # two simulation_ids on the same ledger across restart, in both orders.
        valid = _SyntheticStreamFixture(
            self.root, "m-cr04", simulation_id=SIM_CR04_VALID, snapshot_id="snap-valid"
        )
        lost = _SyntheticStreamFixture(
            self.root,
            "m-cr04",
            simulation_id=SIM_CR04_LOST,
            snapshot_id="snap-missing",
            write_manifest=False,
        )
        self.assertEqual(lost.revision, valid.revision)

        lost_batch = lost.event_rows() + lost.control_rows()
        valid_batch = valid.event_rows() + valid.control_rows()

        states = {}
        for label, first_batch, second_batch in (
            ("lost_then_valid", lost_batch, valid_batch),
            ("valid_then_lost", valid_batch, lost_batch),
        ):
            with self.subTest(order=label):
                with self._open(label) as ledger:
                    ledger.process(first_batch, batch_id=0)
                # Reopen to verify cache behavior survives restart.
                ledger = self._open(label)
                ledger.process(second_batch, batch_id=1)

                by_sim = {s["simulation_id"]: s for s in ledger.sessions()}
                self.assertEqual(set(by_sim.keys()), {SIM_CR04_LOST, SIM_CR04_VALID})

                s_lost = by_sim[SIM_CR04_LOST]
                self.assertEqual(s_lost["status"], "complete")
                self.assertEqual(s_lost["event_count"], 5)
                self.assertIsNone(s_lost["hits"])
                self.assertIsNone(s_lost["damage"])
                self.assertIsNone(s_lost["kills"])
                self.assertIsNone(s_lost["alive"])
                self.assertIsNone(s_lost["alive_teams"])
                self.assertEqual(s_lost["metadata_reason"], "manifest_unavailable")
                self.assertEqual(s_lost["alive_reason"], "manifest_unavailable")
                self.assertEqual(s_lost["source_type"], "unknown")
                self.assertEqual(s_lost["map"], "unknown")

                s_valid = by_sim[SIM_CR04_VALID]
                self.assertEqual(s_valid["status"], "complete")
                self.assertEqual(s_valid["event_count"], 5)
                self.assertEqual(s_valid["hits"], 2)
                self.assertEqual(s_valid["damage"], Decimal(20))
                self.assertEqual(s_valid["kills"], 1)
                self.assertEqual(s_valid["alive"], 2)
                self.assertEqual(s_valid["alive_teams"], 2)
                self.assertIsNone(s_valid["metadata_reason"])
                self.assertIsNone(s_valid["alive_reason"])
                self.assertEqual(s_valid["source_type"], "steam")
                self.assertEqual(s_valid["map"], "Erangel_Main")
                self.assertEqual(s_valid["mode"], "squad-fpp")

                lost_metrics = {
                    c["metric"]
                    for c in ledger.contributions()
                    if c["simulation_id"] == SIM_CR04_LOST
                }
                self.assertEqual(lost_metrics, {"events"})
                states[label] = ledger.logical_state()

        self.assertEqual(states["lost_then_valid"], states["valid_then_lost"])

        # Variant: manifest readable, Bronze match file absent for session 1, restored for session 2.
        match_file = self.root / "data/bronze/matches/steam/m-cr04.json"
        saved_bytes = match_file.read_bytes()
        match_file.unlink()
        try:
            bronze_ledger = self._open("bronze_missing_then_restored")
            lost_with_manifest = _SyntheticStreamFixture(
                self.root,
                "m-cr04-b",
                simulation_id=SIM_CR04_LOST,
                snapshot_id="snap-cr04-b",
            )
            valid_with_manifest = _SyntheticStreamFixture(
                self.root,
                "m-cr04-b",
                simulation_id=SIM_CR04_VALID,
                snapshot_id="snap-cr04-b",
            )
            target_b = self.root / "data/bronze/matches/steam/m-cr04-b.json"
            saved_b = target_b.read_bytes()
            target_b.unlink()
            bronze_ledger.process(lost_with_manifest.event_rows() + lost_with_manifest.control_rows())
            target_b.write_bytes(saved_b)
            bronze_ledger.process(valid_with_manifest.event_rows() + valid_with_manifest.control_rows())
            by_sim = {s["simulation_id"]: s for s in bronze_ledger.sessions()}
            self.assertEqual(by_sim[SIM_CR04_LOST]["metadata_reason"], "match_missing")
            self.assertIsNone(by_sim[SIM_CR04_LOST]["alive"])
            self.assertEqual(by_sim[SIM_CR04_VALID]["hits"], 2)
            self.assertEqual(by_sim[SIM_CR04_VALID]["damage"], Decimal(20))
            self.assertEqual(by_sim[SIM_CR04_VALID]["alive"], 2)
        finally:
            match_file.write_bytes(saved_bytes)

        # Empty roster in valid Bronze document: counts events, alive & combat metrics unknown.
        empty_roster = _SyntheticStreamFixture(
            self.root,
            "m-empty-roster",
            match_doc=_make_match_doc("m-empty-roster", mode="training", rosters=[]),
            simulation_id=SIM_1,
        )
        l_empty = self._open("empty_roster")
        l_empty.process(empty_roster.event_rows() + empty_roster.control_rows())
        s_empty = l_empty.sessions()[0]
        self.assertEqual(s_empty["event_count"], 5)
        self.assertIsNone(s_empty["alive"])
        self.assertEqual(s_empty["alive_reason"], "roster_invalid")
        self.assertIsNone(s_empty["hits"])
        self.assertIsNone(s_empty["damage"])
        self.assertIsNone(s_empty["kills"])

        # Verified metadata is cached once per revision across restarts.
        cached = _SyntheticStreamFixture(self.root, "m-cached", simulation_id=SIM_1)
        with self._open("cached") as l_cache:
            l_cache.process(cached.event_rows(0, 1))
        (self.root / f"manifests/{cached.snapshot_id}.json").unlink()
        (self.root / "data/bronze/matches/steam/m-cached.json").unlink()
        l_cache = self._open("cached")
        l_cache.process(cached.event_rows(2, 3, 4) + cached.control_rows())
        s_cached = l_cache.sessions()[0]
        self.assertEqual((s_cached["hits"], s_cached["damage"], s_cached["alive"]), (2, Decimal(20), 2))

        # Unknown revival rule and repeated victim death must return alive=None.
        p1 = _actor(1, "account.qa_t1_p1", 0)
        p2 = _actor(2, "account.qa_t2_p1", 1000)
        double_kill = _SyntheticStreamFixture(
            self.root,
            "m-revive",
            telemetry=[
                {"_T": "LogPlayerKillV2", "_D": _utc("2026-12-01", 10), "killer": p1, "victim": p2},
                {"_T": "LogPlayerKillV2", "_D": _utc("2026-12-01", 20), "killer": p1, "victim": p2},
            ],
        )
        l_died_twice = self._open("died_twice")
        l_died_twice.process(double_kill.event_rows())
        self.assertEqual(
            (l_died_twice.sessions()[0]["alive"], l_died_twice.sessions()[0]["alive_reason"]),
            (None, "died_twice"),
        )
        l_no_rule = self._open("no_rule", revival_rule=None)
        l_no_rule.process(double_kill.event_rows(0))
        self.assertEqual(
            (l_no_rule.sessions()[0]["alive"], l_no_rule.sessions()[0]["alive_reason"]),
            (None, "revival_rule_unknown"),
        )

    def test_ac1_source_revision_manifest_enforcement_cr009_02_03(self):
        # CR-009-02: manifest-verified source vs unverified claim.
        cup = _SyntheticStreamFixture(
            self.root, "m-cup", simulation_id=SIM_1, tournament_id="cup-alpha"
        )
        steam = _SyntheticStreamFixture(self.root, "m-steam", simulation_id=SIM_2)
        ledger = self._open("source_check")
        ledger.process(
            [
                steam.row(steam.envelope(0, source_type="tournament", tournament_id="cup-alpha")),
                cup.row(cup.envelope(0, tournament_id="cup-beta")),
            ]
        )
        self.assertEqual(
            [q["reason"] for q in ledger.rows("quarantine")],
            ["invalid_source", "source_conflict"],
        )
        self.assertEqual(ledger.sessions(), [])
        # Controls arrive before wrong event, then valid events arrive.
        ledger.process(cup.control_rows())
        ledger.process([cup.row(cup.envelope(0, tournament_id="cup-beta"))])
        ledger.process(cup.event_rows() + steam.event_rows() + steam.control_rows())
        by_mid = {s["match_id"]: s for s in ledger.sessions()}
        self.assertEqual(
            (by_mid["m-cup"]["source_type"], by_mid["m-cup"]["tournament_id"], by_mid["m-cup"]["status"]),
            ("tournament", "cup-alpha", "complete"),
        )
        self.assertEqual(
            (by_mid["m-steam"]["source_type"], by_mid["m-steam"]["tournament_id"], by_mid["m-steam"]["status"]),
            ("steam", None, "complete"),
        )

        # Unverified tournament claims stay unknown until confirmed by a readable manifest.
        unverified = _SyntheticStreamFixture(
            self.root,
            "m-unver",
            simulation_id=SIM_1,
            tournament_id="cup-1",
            snapshot_id="snap-unver-missing",
            write_manifest=False,
        )
        l_unver = self._open("unver")
        l_unver.process(unverified.event_rows(0))
        l_unver.process([unverified.row(unverified.envelope(1, tournament_id="cup-2"))])
        l_unver.process(unverified.event_rows(2, 3, 4) + unverified.control_rows())
        self.assertEqual(l_unver.rows("quarantine"), [])
        s_unver = l_unver.sessions()[0]
        self.assertEqual(
            (s_unver["source_type"], s_unver["tournament_id"], s_unver["event_count"]),
            ("unknown", None, 5),
        )
        _write_frozen_manifest(
            self.root / "manifests", "snap-unver-proven", [unverified.manifest_entry]
        )
        l_unver.process(
            [
                unverified.row(
                    unverified.envelope(0),
                    headers=unverified.headers(snapshot_id="snap-unver-proven"),
                )
            ]
        )
        self.assertEqual(
            (l_unver.sessions()[0]["source_type"], l_unver.sessions()[0]["tournament_id"]),
            ("tournament", "cup-1"),
        )
        l_unver.process([unverified.row(unverified.envelope(1, tournament_id="cup-2"))])
        self.assertEqual(
            [q["reason"] for q in l_unver.rows("quarantine")], ["source_conflict"]
        )

        # CR-009-03: wrong revision against readable manifest quarantined without blocking valid revision.
        rev_fixture = _SyntheticStreamFixture(self.root, "m-rev", simulation_id=SIM_1)
        bad_rev = "0" * 64 + "." + "f" * 64
        l_rev = self._open("rev_check")
        bad_rows = [
            rev_fixture.row(doc, headers=rev_fixture.headers(revision=bad_rev))
            for doc in (
                [rev_fixture.envelope(i) for i in range(5)]
                + [rev_fixture.control("MatchEnd"), rev_fixture.control("StreamComplete")]
            )
        ]
        counts = l_rev.process(bad_rows)
        self.assertEqual(counts["quarantined"], 7)
        self.assertEqual(l_rev.sessions(), [])
        self.assertEqual(l_rev.runs(), [])
        l_rev.process(rev_fixture.event_rows() + rev_fixture.control_rows())
        self.assertEqual(l_rev.sessions()[0]["revision"], rev_fixture.revision)
        self.assertEqual(l_rev.runs()[0]["status"], "complete")

        # Multi-match run: second match missing manifest with wrong revision -> run incomplete.
        m_a = _SyntheticStreamFixture(self.root, "m-run-a", simulation_id=SIM_1, snapshot_id="snap-run-pair")
        m_b = _SyntheticStreamFixture(self.root, "m-run-b", simulation_id=SIM_1, write_manifest=False)
        _write_frozen_manifest(
            self.root / "manifests", "snap-run-pair", [m_a.manifest_entry, m_b.manifest_entry]
        )
        l_run = self._open("run_pinned_rev")
        l_run.process(m_a.event_rows() + m_a.control_rows())
        l_run.process(
            [
                m_b.row(
                    doc,
                    headers=m_b.headers(snapshot_id="snap-absent", revision=bad_rev),
                )
                for doc in (
                    [m_b.envelope(i) for i in range(5)]
                    + [m_b.control("MatchEnd"), m_b.control("StreamComplete")]
                )
            ]
        )
        self.assertEqual(l_run.runs()[0]["status"], "incomplete")

        # Path A isolates revisions of the same M; Path B quarantines second revision as revision_conflict.
        live_1 = _SyntheticStreamFixture(self.root, "m-live-rev", simulation_id=None, snapshot_id="snap-live-1")
        live_2 = _SyntheticStreamFixture(
            self.root,
            "m-live-rev",
            telemetry=_f009_telemetry(include_end=False),
            simulation_id=None,
            snapshot_id="snap-live-2",
        )
        l_live = self._open("live_revs", mode=INCREMENTAL)
        l_live.process(live_1.event_rows() + live_1.control_rows() + live_2.event_rows())
        self.assertEqual(
            {s["revision"]: (s["status"], s["event_count"]) for s in l_live.sessions()},
            {live_1.revision: ("complete", 5), live_2.revision: ("open", 4)},
        )
        self.assertEqual(l_live.runs(), [])

    def test_ac2_f009_windows_boundaries_phase_ties_and_interleaved_years(self):
        # Independent sub-second boundary and phase tie-breaking counterexample:
        # Start at 00:00:00.500Z:
        # - idx 0: hit at 00:00:00.499Z -> window -1 [-60, 0), phase unknown
        # - idx 1: hit at 00:01:00.499999999Z -> window 0 [0, 60), tie with idx 2 (PhaseChange 2) -> phase MUST stay unknown
        # - idx 2: LogPhaseChange phase=2 at 00:01:00.499999999Z
        # - idx 3: hit at 00:01:00.500Z -> exact boundary -> window 1 [60, 120), phase "2"
        # - idx 4: LogMatchStart at 00:00:00.500Z (arrives late!)
        p1 = _actor(1, "account.qa_t1_p1", 0)
        p2 = _actor(2, "account.qa_t2_p1", 2000)

        def dmg(ts, amount):
            return {
                "_T": "LogPlayerTakeDamage",
                "_D": ts,
                "attacker": p1,
                "victim": p2,
                "damage": amount,
                "damageTypeCategory": "Damage_Gun",
                "damageCauserName": "WeapHK416_C",
            }

        tel = [
            dmg("2026-12-01T00:00:00.499Z", 5),
            dmg("2026-12-01T00:01:00.499999999Z", 10),
            {"_T": "LogPhaseChange", "_D": "2026-12-01T00:01:00.499999999Z", "phase": 2},
            dmg("2026-12-01T00:01:00.500Z", 15),
            {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00.500Z"},
        ]
        fx = _SyntheticStreamFixture(self.root, "m-boundary", telemetry=tel, simulation_id=SIM_1)
        ledger = self._open("boundary")

        # Send without LogMatchStart first -> anchor_source = "first_event".
        ledger.process(fx.event_rows(0, 1, 2, 3))
        self.assertEqual(ledger.sessions()[0]["anchor_source"], "first_event")

        # Now send late LogMatchStart + duplicate of idx 1.
        counts = ledger.process(fx.event_rows(4, 1))
        self.assertEqual((counts["accepted"], counts["duplicates"]), (1, 1))
        self.assertEqual(ledger.sessions()[0]["anchor_source"], "match_start")

        hits = {
            (c["window_index"], c["phase"], c["dimension"]): (c["n"], c["value"])
            for c in ledger.contributions()
            if c["metric"] == "hits"
        }
        self.assertEqual(
            hits,
            {
                (-1, "unknown", "1"): (1, Decimal(5)),
                (0, "unknown", "1"): (1, Decimal(10)),
                (1, "2", "1"): (1, Decimal(15)),
            },
        )

        # Two historical years interleaved, shuffled, with mid-stream restart vs clean single batch.
        m_2024 = _SyntheticStreamFixture(
            self.root, "m-y2024", telemetry=_f009_telemetry("2024-03-15"), simulation_id=SIM_1
        )
        m_2026 = _SyntheticStreamFixture(
            self.root, "m-y2026", telemetry=_f009_telemetry("2026-12-01"), simulation_id=SIM_2
        )
        interleaved = [
            row
            for pair in zip(
                m_2024.event_rows() + m_2024.control_rows(),
                m_2026.event_rows() + m_2026.control_rows(),
            )
            for row in pair
        ]
        clean = self._open("years_clean")
        clean.process(interleaved)

        shuffled = list(interleaved)
        random.Random(42).shuffle(shuffled)
        restarted = self._open("years_restart")
        for idx, row in enumerate(shuffled):
            restarted.process([row], batch_id=idx)
            if idx == 6:
                restarted.close()
                restarted = self._open("years_restart")

        self.assertEqual(restarted.logical_state(), clean.logical_state())
        self.assertEqual(
            {(s["match_id"], s["status"], s["event_count"], s["hits"], s["damage"]) for s in restarted.sessions()},
            {
                ("m-y2024", "complete", 5, 2, Decimal(20)),
                ("m-y2026", "complete", 5, 2, Decimal(20)),
            },
        )

    def test_ac2_quarantine_schema_payload_and_safety_cr009_01(self):
        fx = _SyntheticStreamFixture(self.root, "m-quar", simulation_id=SIM_1)
        good = fx.envelope(1)

        # Targeted decode() negative checks (CR-009-01 + schema + invalid_json + path isolation).
        missing_ingest = {k: v for k, v in good.items() if k != "ingestion_time"}
        no_t = {k: v for k, v in fx.telemetry[1].items() if k != "_T"}
        no_d = {k: v for k, v in fx.telemetry[1].items() if k != "_D"}
        decode_cases = [
            (missing_ingest, "missing_field"),
            (["not", "a", "dict"], "invalid_schema"),
            ({**good, "schema_version": 2}, "unsupported_schema_version"),
            ({**good, "event_index": -1}, "invalid_event_index"),
            ({**good, "event_index": True}, "invalid_event_index"),
            ({**good, "event_id": '["steam","m-quar",99]'}, "event_id_mismatch"),
            ({**good, "match_id": "../escape"}, "invalid_match_key"),
            ({**good, "match_id": "other"}, "key_mismatch"),
            ({**good, "source_type": "tournament", "tournament_id": "cup"}, "invalid_source"),
            ({**good, "event_time": "2026-12-01T00:01:00"}, "invalid_event_time"),
            ({**good, "payload": "bad"}, "invalid_payload"),
            ({**good, "payload": no_t}, "payload_mismatch"),
            ({**good, "payload": no_d}, "payload_mismatch"),
            ({**good, "event_time": "2026-12-01T00:01:01Z"}, "payload_mismatch"),
            ({**good, "playback_speed": 0}, "invalid_simulation"),
            ({**good, "simulation_id": None}, "wrong_path"),
            (fx.control("UnknownControl"), "invalid_control"),
            (fx.control("MatchEnd", expected_count=-1), "invalid_control"),
        ]
        for doc, want_reason in decode_cases:
            with self.subTest(reason=want_reason):
                row = fx.row(doc)
                with self.assertRaises(Invalid) as caught:
                    decode(SIMULATION, row["key"], row["value"], row["headers"])
                self.assertEqual(caught.exception.reason, want_reason)

        for raw_value, want_reason in ((None, "missing_value"), (b"{", "invalid_json")):
            with self.subTest(reason=want_reason):
                row = fx.row(None, value=raw_value)
                with self.assertRaises(Invalid) as caught:
                    decode(SIMULATION, row["key"], row["value"], row["headers"])
                self.assertEqual(caught.exception.reason, want_reason)

        # Path A rejects non-null simulation_id / simulation_time / playback_speed.
        live_fx = _SyntheticStreamFixture(self.root, "m-live-neg", simulation_id=None)
        for bad_live in (
            live_fx.envelope(0, simulation_time="2026-12-29T00:00:00Z"),
            live_fx.envelope(0, playback_speed=1.0),
        ):
            row = live_fx.row(bad_live)
            with self.assertRaises(Invalid) as caught:
                decode(INCREMENTAL, row["key"], row["value"], row["headers"])
            self.assertEqual(caught.exception.reason, "wrong_path")

        # Quarantine isolation: payload_mismatch, invalid_json, payload_conflict, control_conflict.
        ledger = self._open("quar")
        bad_payload_rows = [
            fx.row(fx.envelope(1, payload=no_t)),
            fx.row(fx.envelope(1, payload=no_d)),
            fx.row(None, value=b"{"),
        ]
        ledger.process(bad_payload_rows)
        self.assertEqual(ledger.sessions(), [])

        mutated = {**fx.telemetry[1], "damage": 77}
        valid_ev1 = fx.event_rows(1)[0]
        conflict_ev1 = fx.row(fx.envelope(1, payload=mutated))
        valid_ctrl = fx.control_rows()[0]
        conflict_ctrl = fx.row(fx.control("MatchEnd", sent_count=99))
        ledger.process([valid_ev1, conflict_ev1, valid_ctrl, conflict_ctrl])
        # Reprocessing the same malformed JSON offset must remain idempotent.
        ledger.process([bad_payload_rows[2]])

        quar = ledger.rows("quarantine")
        self.assertEqual(
            [q["reason"] for q in quar],
            [
                "payload_mismatch",
                "payload_mismatch",
                "invalid_json",
                "payload_conflict",
                "control_conflict",
            ],
        )
        self.assertEqual(
            [q["offset"] for q in quar],
            [r["offset"] for r in (*bad_payload_rows, conflict_ev1, conflict_ctrl)],
        )
        for q in quar:
            self.assertEqual(
                set(q.keys()), {"topic", "partition", "offset", "reason", "processing_time"}
            )
        self.assertEqual(
            (ledger.sessions()[0]["event_count"], ledger.sessions()[0]["damage"]),
            (1, Decimal(10)),
        )

        # Safety checks: StreamConfig validation, .git state_root refusal, single writer, identity lock.
        paths = {
            "bootstrap": "127.0.0.1:9092",
            "state_root": self.root / "state",
            "data_root": self.root / "data",
            "manifest_dir": self.root / "manifests",
        }
        for bad_cfg in (
            {"mode": "bad"},
            {"generation": "../escape"},
            {"max_offsets_per_trigger": 0},
            {"poll_s": 0},
        ):
            with self.assertRaises(ValueError):
                StreamConfig(**{"mode": SIMULATION, **paths, **bad_cfg})

        git_dir = self.root / "repo_fake"
        (git_dir / ".git").mkdir(parents=True)
        with self.assertRaisesRegex(ValueError, "Git"):
            open_ledger(StreamConfig(SIMULATION, **{**paths, "state_root": git_dir / "state"}))

        with self._open("single_writer"):
            with self.assertRaisesRegex(StreamError, "another writer"):
                self._open("single_writer")
        with self.assertRaisesRegex(StreamError, "new generation"):
            self._open("single_writer", mode=INCREMENTAL)

    def test_ac4_reconciliation_grace_cleanup_late_correction_and_incomplete(self):
        fx = _SyntheticStreamFixture(self.root, "m-ac4", simulation_id=SIM_1)
        ledger = self._open("grace", grace_s=10.0, timeout_s=60.0)
        ledger.process(fx.event_rows() + fx.control_rows())
        self.assertEqual(ledger.active_sessions, 1)

        # Before grace ends, session remains in memory; at grace boundary, evicted.
        self.now += 9.5
        ledger.sweep()
        self.assertEqual(ledger.active_sessions, 1)
        self.now += 0.5
        ledger.sweep()
        self.assertEqual(ledger.active_sessions, 0)
        self.assertIsNotNone(ledger.sessions()[0]["released_at"])

        # Duplicate after release does not bump version or add correction.
        dup_res = ledger.process(fx.event_rows(2))
        self.assertEqual((dup_res["duplicates"], dup_res["accepted"]), (1, 0))
        self.assertEqual(ledger.sessions()[0]["version"], 1)
        self.assertEqual(ledger.corrections(), [])

        # Missing event causes timeout -> incomplete -> evicted; late event triggers version 2 correction.
        l_late = self._open("late_corr", grace_s=10.0, timeout_s=60.0)
        l_late.process(fx.event_rows(0, 1, 3, 4) + fx.control_rows())
        self.assertEqual(
            (l_late.sessions()[0]["status"], l_late.sessions()[0]["reason"]),
            ("open", "count_mismatch"),
        )
        self.now += 60.0
        l_late.sweep()
        self.assertEqual(
            (l_late.sessions()[0]["status"], l_late.sessions()[0]["hits"], l_late.active_sessions),
            ("incomplete", 1, 0),
        )
        l_late.process(fx.event_rows(2))
        s_corr = l_late.sessions()[0]
        self.assertEqual(
            (s_corr["status"], s_corr["version"], s_corr["hits"], s_corr["damage"], l_late.active_sessions),
            ("complete", 2, 2, Decimal(20), 0),
        )
        self.assertEqual(
            [(c["event_index"], c["version"]) for c in l_late.corrections()], [(2, 2)]
        )
        self.assertEqual(l_late.logical_state(), ledger.logical_state())

        # Incomplete on missing controls and truncated when LogMatchEnd absent.
        cut = _SyntheticStreamFixture(
            self.root, "m-cut", telemetry=_f009_telemetry(include_end=False), simulation_id=SIM_2
        )
        for name, rows, want_status, want_reason, want_trunc in (
            ("missing_both_controls", fx.event_rows(), "incomplete", "missing_MatchEnd", False),
            ("missing_stream_complete", fx.event_rows() + fx.control_rows()[:1], "incomplete", "missing_StreamComplete", False),
            (
                "digest_mismatch",
                fx.event_rows()
                + [
                    fx.row(fx.control(kind, event_id_sha256="a" * 64))
                    for kind in ("MatchEnd", "StreamComplete")
                ],
                "incomplete",
                "digest_mismatch",
                False,
            ),
            ("truncated_no_controls", cut.event_rows(), "incomplete", "missing_MatchEnd", True),
            ("truncated_with_controls", cut.event_rows() + cut.control_rows(), "complete", None, True),
        ):
            with self.subTest(case=name):
                l_case = self._open(name, timeout_s=60.0)
                l_case.process(rows)
                self.now += 60.0
                l_case.sweep()
                s = l_case.sessions()[0]
                self.assertEqual(
                    (s["status"], s["reason"], s["truncated"], l_case.active_sessions),
                    (want_status, want_reason, want_trunc, 0),
                )
                self.assertEqual(l_case.runs()[0]["status"], want_status)

        # Lag and backlog tracking.
        l_lag = self._open("lag_metrics")
        l_lag.process(fx.event_rows(0, 1, 2), batch_id=3)
        self.assertEqual([(r["seq"], r["backlog"]) for r in l_lag.rows("batch_offsets")], [(1, 3)])
        l_lag.record_progress(
            [
                {
                    "runId": "run-qa",
                    "batchId": 3,
                    "sources": [
                        {
                            "endOffset": {"qa.topic": {"0": 3, "1": 4}},
                            "latestOffset": '{"qa.topic":{"0":10,"1":4}}',
                        }
                    ],
                }
            ]
        )
        self.assertEqual(
            [(r["partition"], r["lag"]) for r in l_lag.rows("lag")],
            [(0, 7), (1, 0)],
        )

    def test_compose_single_node_kraft_contract(self):
        compose = (REPO_ROOT / "infra/compose/kafka.yaml").read_text(encoding="utf-8")
        for expected in (
            "KAFKA_PROCESS_ROLES: broker,controller",
            "KAFKA_NODE_ID: 1",
            '127.0.0.1:9092:9092',
            'KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"',
            TOPICS[INCREMENTAL],
            TOPICS[SIMULATION],
            "--partitions 3 --replication-factor 1",
        ):
            self.assertIn(expected, compose)


class TestTask009KafkaSparkIntegration(unittest.TestCase):
    """End-to-end QA with real Kafka KRaft, broker restart, Go publisher CLI and one Spark local[2]."""

    @classmethod
    def setUpClass(cls):
        from kafka import KafkaConsumer, KafkaProducer
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError
        from pyspark.errors import StreamingQueryException
        from pyspark.sql import SparkSession

        cls._KafkaConsumer = KafkaConsumer
        cls._KafkaProducer = KafkaProducer
        cls._StreamingQueryException = StreamingQueryException

        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        cls.data = cls.root / "data"
        cls.manifests = cls.root / "manifests"
        cls.state = cls.root / "state"
        cls.manifests.mkdir(parents=True)
        cls.kafka = os.environ["WWDM_KAFKA"]
        cls._broker_proc = None

        # 1. Synthetic Bronze fixtures:
        #    - m-f009 (steam, 2026-12-01, full roster, 5 valid + 1 invalid null-_D rejected by Go)
        #    - m-2024 (steam, 2024-05-10, empty roster, truncated 4 events -> interleaved historical year)
        #    - m-tour (tournament cup-qa, 2025-08-20, verified provenance, 4 events, 1 hit dmg 15, 1 kill)
        #    - m-cr04 (steam, 2026-12-01, dedicated match for end-to-end CR-009-04 lost->valid across restart)
        cls.f009_tel = _f009_telemetry("2026-12-01", include_end=True, include_invalid=True)
        cls.f009_digests = _write_bronze_pair(
            cls.data, "steam", "m-f009", _make_match_doc("m-f009"), cls.f009_tel
        )
        cls.m2024_tel = _f009_telemetry("2024-05-10", include_end=False, include_invalid=False)
        cls.m2024_digests = _write_bronze_pair(
            cls.data,
            "steam",
            "m-2024",
            _make_match_doc("m-2024", map_name="Baltic_Main", mode="training", rosters=[]),
            cls.m2024_tel,
        )
        p1 = _actor(1, "account.qa_t1_p1", 0)
        p2 = _actor(2, "account.qa_t2_p1", 4000)
        cls.tour_tel = [
            {"_T": "LogMatchStart", "_D": _utc("2025-08-20", 0)},
            {
                "_T": "LogPlayerTakeDamage",
                "_D": _utc("2025-08-20", 10),
                "attacker": p1,
                "victim": p2,
                "damage": 15,
                "damageTypeCategory": "Damage_Gun",
                "damageCauserName": "WeapAK47_C",
            },
            {"_T": "LogPlayerKillV2", "_D": _utc("2025-08-20", 20), "killer": p1, "victim": p2},
            {"_T": "LogMatchEnd", "_D": _utc("2025-08-20", 30)},
        ]
        cls.tour_digests = _write_bronze_pair(
            cls.data,
            "tournament",
            "m-tour",
            _make_match_doc("m-tour", shard="tournament", map_name="Desert_Main"),
            cls.tour_tel,
        )
        _write_tournament_provenance(
            cls.data,
            "snap-src",
            "run-qa",
            "cup-qa",
            "tournament",
            "m-tour",
            cls.tour_digests["manifest_sha256"],
        )

        cls.cr04_tel = _f009_telemetry("2026-12-01", include_end=True, include_invalid=False)
        cls.cr04_digests = _write_bronze_pair(
            cls.data, "steam", "m-cr04", _make_match_doc("m-cr04"), cls.cr04_tel
        )
        _write_frozen_manifest(
            cls.manifests,
            "snap-cr04",
            [
                {
                    "shard": "steam",
                    "match_id": "m-cr04",
                    "source_type": "steam",
                    "tournament_id": None,
                    "match_sha256": cls.cr04_digests["match_sha256"],
                    "telemetry_sha256": cls.cr04_digests["telemetry_sha256"],
                }
            ],
        )

        cls.bronze_before = _tree_digests(cls.data / "bronze")

        # 2. Build Go publisher CLI offline once.
        cls.publisher_bin = cls.root / "publisher"
        subprocess.run(
            [
                "go",
                "build",
                "-buildvcs=false",
                "-o",
                str(cls.publisher_bin),
                "./internal/simulator/publisher",
            ],
            cwd=REPO_ROOT,
            check=True,
            timeout=600,
        )

        # 3. Create both contract topics with 3 partitions, RF=1.
        admin = KafkaAdminClient(bootstrap_servers=cls.kafka)
        try:
            try:
                admin.create_topics(
                    [
                        NewTopic(name=topic, num_partitions=3, replication_factor=1)
                        for topic in TOPICS.values()
                    ]
                )
            except TopicAlreadyExistsError:
                pass
        finally:
            cls._close_kafka_client(admin)

        # 4. Run Go publisher Path B concurrently for 3 matches (30x speed, queue=2).
        procs = {
            "m-f009": cls._spawn_publisher("simulation", "m-f009", "--speed", "30", "--queue", "2"),
            "m-2024": cls._spawn_publisher("simulation", "m-2024", "--speed", "30", "--queue", "2"),
            "m-tour": cls._spawn_publisher(
                "simulation",
                "m-tour",
                "--source",
                "tournament",
                "--shard",
                "tournament",
                "--tournament-id",
                "cup-qa",
                "--sources-snapshot",
                "snap-src",
                "--speed",
                "30",
                "--queue",
                "2",
            ),
        }
        cls.sim_reports = {mid: cls._finish_publisher(proc) for mid, proc in procs.items()}

        # Read the 19 Go-published simulation records (7 + 6 + 6).
        cls.sim_go_messages = cls._read_topic(TOPICS[SIMULATION], 19)

        # 5. Inject Phase 1 chaos into simulation topic:
        #    - 5 shuffled duplicates of m-f009 events (same partition as original)
        #    - 1 payload_conflict for m-f009 event_index=1 (same partition as original)
        #    - 1 unsupported_schema_version record
        #    - 1 invalid_json record (malformed JSON bytes)
        #    - 7 records for SIM_CR04_LOST (m-cr04 with missing manifest snap-missing-qa)
        cls.sim_dups_count = cls._inject_sim_phase1()

        # 6. Real Kafka KRaft broker restart while Go Path A publisher retries.
        cls._stop_broker()
        waiting_live = cls._spawn_publisher(
            "incremental", "m-f009", "--attempts", "40", "--queue", "2"
        )
        time.sleep(1.0)
        cls._start_broker()
        cls.live_report = cls._finish_publisher(waiting_live)

        cls.live_go_messages = cls._read_topic(TOPICS[INCREMENTAL], 7)
        cls.live_dups_count = cls._inject_live_duplicates()

        # 7. Single local[2] SparkSession with console progress disabled.
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("wwdm-qa-task009")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.addClassCleanup(cls.spark.stop)

        # Phase 1 stream consumption (SIM_CR04_LOST persisted and ledger closed).
        sim_straight_cfg = cls._config(SIMULATION, "straight", max_offsets=5)
        run_stream(cls.spark, sim_straight_cfg)
        with open_ledger(sim_straight_cfg) as ledger:
            cls.phase1_cr04_session = next(
                s for s in ledger.sessions() if s["simulation_id"] == SIM_CR04_LOST
            )

        # Phase 2: inject SIM_CR04_VALID (same m-cr04 revision, valid manifest) and resume stream.
        cls._inject_sim_phase2_cr04_valid()
        run_stream(cls.spark, sim_straight_cfg)

        # Consume Path A (incremental).
        live_straight_cfg = cls._config(INCREMENTAL, "straight", max_offsets=4)
        run_stream(cls.spark, live_straight_cfg)

        # Collect shared materializations for straight runs.
        cls.results = {}
        for mode, cfg in ((SIMULATION, sim_straight_cfg), (INCREMENTAL, live_straight_cfg)):
            with open_ledger(cfg) as ledger:
                cls.results[mode] = {
                    "state": ledger.logical_state(),
                    "sessions": ledger.sessions(),
                    "contributions": ledger.contributions(),
                    "events": ledger.events(),
                    "runs": ledger.runs(),
                    "quarantine": ledger.rows("quarantine"),
                    "batches": ledger.rows("batches"),
                    "batch_offsets": ledger.rows("batch_offsets"),
                    "lag": ledger.rows("lag"),
                    "ledger_bytes": (cfg.directory / "ledger.db").stat().st_size,
                    "checkpoint_bytes": _dir_bytes(cfg.directory / "checkpoint"),
                }

        # 8. AC3 crash-after-write-before-checkpoint and restart on SIMULATION.
        crash_cfg = cls._config(SIMULATION, "crash_restart", max_offsets=5)

        def fail_before_checkpoint(batch_id):
            if batch_id == 1:
                raise RuntimeError("qa injected crash after ledger write before checkpoint")

        cls.crash_raised = False
        try:
            run_stream(cls.spark, crash_cfg, after_write=fail_before_checkpoint)
        except cls._StreamingQueryException:
            cls.crash_raised = True
        run_stream(cls.spark, crash_cfg)
        with open_ledger(crash_cfg) as ledger:
            cls.crash_result = {
                "state": ledger.logical_state(),
                "batches": ledger.rows("batches"),
                "quarantine": ledger.rows("quarantine"),
            }

        # 9. Emit concise synthetic EVIDENCE metrics for the lead.
        sim_lag = {}
        for row in cls.results[SIMULATION]["lag"]:
            sim_lag[row["batch_id"]] = sim_lag.get(row["batch_id"], 0) + row["lag"]
        print(
            "EVIDENCE",
            json.dumps(
                {
                    "suite": "TASK-009-QA",
                    "sim_sessions": len(cls.results[SIMULATION]["sessions"]),
                    "sim_rows": sum(r["rows"] for r in cls.results[SIMULATION]["batches"]),
                    "sim_batches": len(cls.results[SIMULATION]["batches"]),
                    "sim_quarantined": len(cls.results[SIMULATION]["quarantine"]),
                    "sim_lag_by_batch": [sim_lag[k] for k in sorted(sim_lag)],
                    "sim_max_backlog": max(r["rows"] for r in cls.results[SIMULATION]["batches"]),
                    "sim_ledger_bytes": cls.results[SIMULATION]["ledger_bytes"],
                    "sim_checkpoint_bytes": cls.results[SIMULATION]["checkpoint_bytes"],
                    "inc_sessions": len(cls.results[INCREMENTAL]["sessions"]),
                    "inc_rows": sum(r["rows"] for r in cls.results[INCREMENTAL]["batches"]),
                    "inc_ledger_bytes": cls.results[INCREMENTAL]["ledger_bytes"],
                    "crash_restart_equal": cls.crash_result["state"] == cls.results[SIMULATION]["state"],
                    "broker_restarted": cls._broker_proc is not None,
                    "real_data": "NOT RUN",
                },
                sort_keys=True,
            ),
            flush=True,
        )

    @classmethod
    def _close_kafka_client(cls, client):
        try:
            if isinstance(client, cls._KafkaConsumer):
                client.close(autocommit=False)
            else:
                client.close()
        finally:
            for owner in (client, getattr(client, "_sender", None)):
                inner = getattr(owner, "_client", None)
                if inner is None:
                    continue
                for attr in ("_wake_r", "_wake_w", "_selector"):
                    res = getattr(inner, attr, None)
                    if res is not None:
                        try:
                            res.close()
                        except Exception:
                            pass

    @classmethod
    def _config(cls, mode, generation, *, max_offsets=5):
        return StreamConfig(
            mode,
            cls.kafka,
            cls.state,
            cls.data,
            cls.manifests,
            generation=generation,
            max_offsets_per_trigger=max_offsets,
            poll_s=0.5,
        )

    @classmethod
    def _spawn_publisher(cls, mode, match_id, *extra, manifest_dir=None, broker=None):
        return subprocess.Popen(
            [
                str(cls.publisher_bin),
                "--mode",
                mode,
                "--match-id",
                match_id,
                "--data-dir",
                str(cls.data),
                "--manifest-dir",
                str(manifest_dir or cls.manifests),
                "--broker",
                broker or cls.kafka,
                *extra,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

    @staticmethod
    def _finish_publisher(proc, *, expect_ok=True):
        try:
            stdout, stderr = proc.communicate(timeout=240)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise
        if expect_ok and proc.returncode != 0:
            raise AssertionError(f"publisher exit={proc.returncode}: {stderr.decode(errors='replace')}")
        out_text = stdout.decode(errors="replace").strip()
        if expect_ok:
            return json.loads(out_text)
        return proc.returncode, out_text, stderr.decode(errors="replace")

    @classmethod
    def _read_topic(cls, topic, count):
        consumer = cls._KafkaConsumer(
            topic,
            bootstrap_servers=cls.kafka,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            consumer_timeout_ms=30000,
        )
        try:
            return list(itertools.islice(consumer, count))
        finally:
            cls._close_kafka_client(consumer)

    @classmethod
    def _build_cr04_records(cls, simulation_id, snapshot_id):
        key = json.dumps([simulation_id, "steam", "m-cr04"], separators=(",", ":")).encode("utf-8")
        headers = [
            ("snapshot_id", snapshot_id.encode("ascii")),
            ("revision", cls.cr04_digests["revision"].encode("ascii")),
        ]
        order = sorted(range(len(cls.cr04_tel)), key=lambda i: (cls.cr04_tel[i]["_D"], i))
        records = []
        for idx in order:
            ev = cls.cr04_tel[idx]
            env = {
                "schema_version": 1,
                "source_type": "steam",
                "shard": "steam",
                "match_id": "m-cr04",
                "tournament_id": None,
                "event_index": idx,
                "event_id": f'["steam","m-cr04",{idx}]',
                "event_type": ev["_T"],
                "payload": ev,
                "event_time": ev["_D"],
                "simulation_id": simulation_id,
                "simulation_time": "2026-12-29T00:00:00Z",
                "playback_speed": 30.0,
                "ingestion_time": "2026-12-29T00:00:00Z",
            }
            records.append((key, json.dumps(env, separators=(",", ":")).encode("utf-8"), headers))
        digest = hashlib.sha256(
            "".join(f'["steam","m-cr04",{i}]\n' for i in order).encode("utf-8")
        ).hexdigest()
        for kind in ("MatchEnd", "StreamComplete"):
            ctrl = {
                "schema_version": 1,
                "control_type": kind,
                "simulation_id": simulation_id,
                "shard": "steam",
                "match_id": "m-cr04",
                "truncated": False,
                "expected_count": 5,
                "sent_count": 5,
                "rejected_count": 0,
                "event_id_sha256": digest,
            }
            records.append((key, json.dumps(ctrl, separators=(",", ":")).encode("utf-8"), headers))
        return records

    @classmethod
    def _inject_sim_phase1(cls):
        f009_key = json.dumps(
            [cls.sim_reports["m-f009"]["simulation_id"], "steam", "m-f009"],
            separators=(",", ":"),
        ).encode("utf-8")
        f009_events = [
            m
            for m in cls.sim_go_messages
            if m.key == f009_key and b"control_type" not in m.value
        ]
        dups = list(f009_events)
        random.Random(19).shuffle(dups)

        # Build payload conflict on event_index 1 (damage 10 -> 99) on the SAME partition.
        ev1_msg = next(m for m in f009_events if json.loads(m.value)["event_index"] == 1)
        conflict_doc = json.loads(ev1_msg.value)
        conflict_doc["payload"]["damage"] = 99
        conflict_bytes = json.dumps(conflict_doc, separators=(",", ":")).encode("utf-8")

        producer = cls._KafkaProducer(bootstrap_servers=cls.kafka, acks="all")
        try:
            for m in dups:
                producer.send(
                    m.topic,
                    value=m.value,
                    key=m.key,
                    headers=list(m.headers),
                    partition=m.partition,
                ).get(timeout=30)
            producer.send(
                ev1_msg.topic,
                value=conflict_bytes,
                key=ev1_msg.key,
                headers=list(ev1_msg.headers),
                partition=ev1_msg.partition,
            ).get(timeout=30)
            producer.send(
                ev1_msg.topic,
                value=b'{"schema_version":2}',
                key=ev1_msg.key,
                headers=list(ev1_msg.headers),
                partition=ev1_msg.partition,
            ).get(timeout=30)
            producer.send(
                ev1_msg.topic,
                value=b"{",
                key=ev1_msg.key,
                headers=list(ev1_msg.headers),
                partition=ev1_msg.partition,
            ).get(timeout=30)
            for key, val, hdrs in cls._build_cr04_records(SIM_CR04_LOST, "snap-missing-qa"):
                producer.send(
                    TOPICS[SIMULATION],
                    value=val,
                    key=key,
                    headers=hdrs,
                    partition=0,
                ).get(timeout=30)
        finally:
            cls._close_kafka_client(producer)
        return len(dups)

    @classmethod
    def _inject_sim_phase2_cr04_valid(cls):
        producer = cls._KafkaProducer(bootstrap_servers=cls.kafka, acks="all")
        try:
            for key, val, hdrs in cls._build_cr04_records(SIM_CR04_VALID, "snap-cr04"):
                producer.send(
                    TOPICS[SIMULATION],
                    value=val,
                    key=key,
                    headers=hdrs,
                    partition=0,
                ).get(timeout=30)
        finally:
            cls._close_kafka_client(producer)

    @classmethod
    def _inject_live_duplicates(cls):
        ev_msgs = [m for m in cls.live_go_messages if b"control_type" not in m.value]
        dups = list(ev_msgs)
        random.Random(23).shuffle(dups)
        producer = cls._KafkaProducer(bootstrap_servers=cls.kafka, acks="all")
        try:
            for m in dups:
                producer.send(
                    m.topic,
                    value=m.value,
                    key=m.key,
                    headers=list(m.headers),
                    partition=m.partition,
                ).get(timeout=30)
        finally:
            cls._close_kafka_client(producer)
        return len(dups)

    @classmethod
    def _stop_broker(cls):
        pid = int(os.environ["WWDM_KAFKA_PID"])
        os.kill(pid, signal.SIGTERM)
        for _ in range(240):
            try:
                done, _ = os.waitpid(pid, os.WNOHANG)
                if done:
                    return
            except ChildProcessError:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    return
            time.sleep(0.25)
        os.kill(pid, signal.SIGKILL)
        try:
            os.waitpid(pid, 0)
        except ChildProcessError:
            pass

    @classmethod
    def _start_broker(cls):
        log = open(cls.root / "broker-restart.log", "w", encoding="utf-8")
        cls.addClassCleanup(log.close)
        proc = subprocess.Popen(
            [
                str(Path(os.environ["KAFKA_HOME"]) / "bin/kafka-server-start.sh"),
                os.environ["WWDM_KAFKA_CONFIG"],
            ],
            stdout=log,
            stderr=log,
        )
        cls._broker_proc = proc
        cls.addClassCleanup(cls._cleanup_broker)
        os.environ["WWDM_KAFKA_PID"] = str(proc.pid)
        host, port = cls.kafka.split(":")
        for _ in range(240):
            if proc.poll() is not None:
                break
            try:
                with socket.create_connection((host, int(port)), timeout=1):
                    return
            except OSError:
                time.sleep(0.5)
        raise AssertionError("Kafka KRaft broker failed to restart")

    @classmethod
    def _cleanup_broker(cls):
        proc = cls._broker_proc
        if proc is None or proc.poll() is not None:
            return
        proc.terminate()
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)

    def test_ac1_kafka_keys_headers_backpressure_and_publisher_cli_errors(self):
        # Verify Go Path B reports and Kafka message structure.
        expected_counts = {
            "m-f009": (6, 5, 5, 1, False, [0, 2, 1, 3, 4]),
            "m-2024": (4, 4, 4, 0, True, [0, 2, 1, 3]),
            "m-tour": (4, 4, 4, 0, False, [0, 1, 2, 3]),
        }
        for mid, (inp, exp, sent, rej, trunc, order) in expected_counts.items():
            rep = self.sim_reports[mid]
            self.assertEqual(rep["status"], "complete")
            self.assertEqual(
                (rep["input_count"], rep["expected_count"], rep["sent_count"], rep["rejected_count"]),
                (inp, exp, sent, rej),
            )
            self.assertEqual(rep["truncated"], trunc)
            self.assertEqual(rep["controls_sent"], ["MatchEnd", "StreamComplete"])
            self.assertGreaterEqual(rep["max_queued"], 1)
            self.assertLessEqual(rep["max_queued"], 2)

            shard = "tournament" if mid == "m-tour" else "steam"
            key = json.dumps([rep["simulation_id"], shard, mid], separators=(",", ":")).encode("utf-8")
            msgs = [m for m in self.sim_go_messages if m.key == key]
            self.assertEqual(len(msgs), sent + 2)
            self.assertEqual(len({m.partition for m in msgs}), 1)
            vals = [json.loads(m.value) for m in msgs]
            self.assertEqual(
                [v.get("event_index", v.get("control_type")) for v in vals],
                [*order, "MatchEnd", "StreamComplete"],
            )
            for m in msgs:
                self.assertEqual(
                    dict(m.headers),
                    {
                        "snapshot_id": rep["snapshot_id"].encode("ascii"),
                        "revision": rep["revision"].encode("ascii"),
                    },
                )

        # Verify Path A (published across real broker restart).
        self.assertEqual(self.live_report["status"], "complete")
        self.assertEqual(
            (self.live_report["input_count"], self.live_report["sent_count"], self.live_report["rejected_count"]),
            (6, 5, 1),
        )
        self.assertEqual(self.live_report["controls_sent"], ["MatchEnd", "StreamComplete"])
        self.assertLessEqual(self.live_report["max_queued"], 2)
        self.assertEqual({m.key for m in self.live_go_messages}, {b'[null,"steam","m-f009"]'})
        self.assertEqual(len({m.partition for m in self.live_go_messages}), 1)
        for m in self.live_go_messages:
            val = json.loads(m.value)
            self.assertIsNone(val["simulation_id"])
            if "control_type" not in val:
                self.assertIsNone(val["simulation_time"])
                self.assertIsNone(val["playback_speed"])

        # Targeted Go CLI negative checks: invalid --queue and exhausted retry reporting failed_event_index.
        bad_queue = self._spawn_publisher("incremental", "m-f009", "--queue", "0")
        rc, _, _ = self._finish_publisher(bad_queue, expect_ok=False)
        self.assertEqual(rc, 2)

        fail_manifests = self.root / "fail_manifests"
        fail_manifests.mkdir(exist_ok=True)
        unreachable = self._spawn_publisher(
            "incremental",
            "m-f009",
            "--attempts",
            "1",
            "--backoff",
            "10ms",
            "--timeout",
            "500ms",
            manifest_dir=fail_manifests,
            broker="127.0.0.1:1",
        )
        rc, stdout_txt, _ = self._finish_publisher(unreachable, expect_ok=False)
        self.assertEqual(rc, 1)
        fail_report = json.loads(stdout_txt)
        self.assertEqual(fail_report["status"], "failed")
        self.assertEqual(fail_report["reason"], "sink_error")
        self.assertEqual(fail_report["failed_event_index"], 0)
        self.assertEqual(fail_report["sent_count"], 0)
        self.assertEqual(fail_report["controls_sent"], [])

    def test_ac1_ac2_totals_windows_quarantine_and_cr009_04_end_to_end(self):
        sim = self.results[SIMULATION]
        by_sim = {s["simulation_id"]: s for s in sim["sessions"]}
        self.assertEqual(len(by_sim), 5)

        # m-f009: 5 events, 2 hits, 20 damage, 1 kill, 2 alive players, 2 alive teams.
        s_f009 = by_sim[self.sim_reports["m-f009"]["simulation_id"]]
        self.assertEqual(
            [
                s_f009[k]
                for k in (
                    "status",
                    "truncated",
                    "event_count",
                    "hits",
                    "damage",
                    "kills",
                    "alive",
                    "alive_teams",
                    "source_type",
                    "map",
                    "mode",
                )
            ],
            ["complete", False, 5, 2, Decimal(20), 1, 2, 2, "steam", "Erangel_Main", "squad-fpp"],
        )

        # Exact F009 window contributions (window 0 [0,60) has 1 hit, window 60 [60,120) has 1 hit + 1 kill).
        f009_contrib = {
            (c["window_start_s"], c["metric"], c["dimension"]): (c["n"], c["value"])
            for c in sim["contributions"]
            if c["simulation_id"] == self.sim_reports["m-f009"]["simulation_id"]
        }
        self.assertEqual(
            f009_contrib,
            {
                (0, "events", "LogMatchStart"): (1, None),
                (0, "events", "LogPlayerTakeDamage"): (1, None),
                (0, "hits", "1"): (1, Decimal(10)),
                (60, "events", "LogPlayerTakeDamage"): (1, None),
                (60, "events", "LogPlayerKillV2"): (1, None),
                (60, "events", "LogMatchEnd"): (1, None),
                (60, "hits", "1"): (1, Decimal(10)),
                (60, "kills", "1"): (1, None),
            },
        )

        # m-2024: interleaved historical year kept, empty roster -> alive/combat unknown, truncated=True.
        s_2024 = by_sim[self.sim_reports["m-2024"]["simulation_id"]]
        self.assertEqual(
            [
                s_2024[k]
                for k in (
                    "status",
                    "truncated",
                    "event_count",
                    "hits",
                    "damage",
                    "kills",
                    "alive",
                    "alive_reason",
                )
            ],
            ["complete", True, 4, None, None, None, None, "roster_invalid"],
        )

        # m-tour: verified tournament provenance through Go + Kafka + Spark.
        s_tour = by_sim[self.sim_reports["m-tour"]["simulation_id"]]
        self.assertEqual(
            [
                s_tour[k]
                for k in (
                    "status",
                    "source_type",
                    "tournament_id",
                    "event_count",
                    "hits",
                    "damage",
                    "kills",
                    "alive",
                    "map",
                )
            ],
            ["complete", "tournament", "cup-qa", 4, 1, Decimal(15), 1, 2, "Desert_Main"],
        )

        # CR-009-04 end-to-end across Kafka + Spark restart:
        # Phase 1 persisted SIM_CR04_LOST with manifest_unavailable; Phase 2 SIM_CR04_VALID gets full roster.
        self.assertEqual(self.phase1_cr04_session["metadata_reason"], "manifest_unavailable")
        s_cr_lost = by_sim[SIM_CR04_LOST]
        self.assertEqual(
            [
                s_cr_lost[k]
                for k in ("status", "event_count", "hits", "damage", "kills", "alive", "metadata_reason", "source_type")
            ],
            ["complete", 5, None, None, None, None, "manifest_unavailable", "unknown"],
        )
        s_cr_valid = by_sim[SIM_CR04_VALID]
        self.assertEqual(
            [
                s_cr_valid[k]
                for k in ("status", "event_count", "hits", "damage", "kills", "alive", "alive_teams", "metadata_reason", "source_type")
            ],
            ["complete", 5, 2, Decimal(20), 1, 2, 2, None, "steam"],
        )

        # Quarantine captured invalid_json, payload_conflict and unsupported_schema_version without altering totals.
        self.assertEqual(
            sorted(q["reason"] for q in sim["quarantine"]),
            ["invalid_json", "payload_conflict", "unsupported_schema_version"],
        )

        # Run statuses: 4 with readable manifests are complete, missing-manifest run is unknown.
        runs_by_sim = {r["simulation_id"]: r for r in sim["runs"]}
        self.assertEqual(runs_by_sim[SIM_CR04_LOST]["status"], "unknown")
        self.assertIsNone(runs_by_sim[SIM_CR04_LOST]["matches_expected"])
        for sid in (
            self.sim_reports["m-f009"]["simulation_id"],
            self.sim_reports["m-2024"]["simulation_id"],
            self.sim_reports["m-tour"]["simulation_id"],
            SIM_CR04_VALID,
        ):
            self.assertEqual(runs_by_sim[sid]["status"], "complete")
            self.assertEqual(runs_by_sim[sid]["matches_expected"], 1)

        # Path A (incremental) totals match Path B m-f009 with simulation_id="" and zero runs().
        inc = self.results[INCREMENTAL]
        self.assertEqual(len(inc["sessions"]), 1)
        self.assertEqual(inc["runs"], [])
        s_live = inc["sessions"][0]
        self.assertEqual(s_live["simulation_id"], "")
        for field in ("status", "event_count", "hits", "damage", "kills", "alive", "alive_teams"):
            self.assertEqual(s_live[field], s_f009[field], field)
        self.assertEqual(sum(b["duplicates"] for b in inc["batches"]), self.live_dups_count)

    def test_ac3_crash_before_checkpoint_restart_and_bronze_isolation(self):
        self.assertTrue(self.crash_raised)
        self.assertEqual(self.crash_result["state"], self.results[SIMULATION]["state"])
        self.assertEqual(
            sorted(q["reason"] for q in self.crash_result["quarantine"]),
            ["invalid_json", "payload_conflict", "unsupported_schema_version"],
        )
        replayed = [b for b in self.crash_result["batches"] if b["batch_id"] == 1]
        self.assertEqual(len(replayed), 2)
        self.assertEqual(replayed[0]["rows"], replayed[1]["rows"])
        self.assertEqual(replayed[1]["accepted"], 0)

        # Bronze is untouched and neither Path A nor Path B creates Silver/Gold tables.
        self.assertEqual(_tree_digests(self.data / "bronze"), self.bronze_before)
        for forbidden in (
            self.data / "silver",
            self.data / "gold",
            self.root / "silver",
            self.root / "gold",
        ):
            self.assertFalse(forbidden.exists(), f"unexpected canonical output: {forbidden}")

    def test_ac4_lag_backlog_and_wall_clock_latency_fields(self):
        sim = self.results[SIMULATION]
        # 19 Go + 5 dups + 3 bad + 7 CR04_LOST + 7 CR04_VALID = 41 total rows.
        total_rows = 19 + self.sim_dups_count + 3 + 7 + 7
        self.assertEqual(sum(b["rows"] for b in sim["batches"]), total_rows)
        self.assertEqual(sum(b["backlog"] for b in sim["batch_offsets"]), total_rows)
        self.assertEqual(sum(b["duplicates"] for b in sim["batches"]), self.sim_dups_count)
        self.assertGreater(len(sim["batches"]), 2)

        lag_by_batch = {}
        for row in sim["lag"]:
            lag_by_batch[row["batch_id"]] = lag_by_batch.get(row["batch_id"], 0) + row["lag"]
        self.assertGreater(lag_by_batch[min(lag_by_batch)], 0)
        self.assertEqual(lag_by_batch[max(lag_by_batch)], 0)

        # Wall-clock latency fields preserved without using historical event_time as processing clock.
        self.assertTrue(sim["events"])
        for ev in sim["events"]:
            self.assertTrue(ev["ingestion_time"].endswith("Z"))
            self.assertGreater(ev["processing_time"], 1_700_000_000)


if __name__ == "__main__":
    unittest.main()
