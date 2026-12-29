"""Independent acceptance test suite for WWDM TASK-010 (PostgreSQL Serving & Reconciliation).

Expected outcomes derived from tasks/TASK-010.md, docs/architecture/streaming.md,
docs/architecture/data-model.md, docs/product/analytics.md, docs/testing/fixtures.md
(F007, F010, F011, F012), and docs/testing/test-strategy.md.
Uses disposable PostgreSQL at WWDM_PG_DSN, temp directories, and offline synthetic data only.
"""

import dataclasses
import hashlib
import itertools
import json
import os
import tempfile
import threading
import time
import unittest
import uuid
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

import pyarrow
import pyarrow.parquet
from psycopg import conninfo, errors, sql

from pipelines.normalize import normalize_snapshot, read_table
from pipelines.stream import INCREMENTAL, SIMULATION, Ledger
from services.serving import (
    CANONICAL_ROLE,
    DEFINITION,
    SIMULATION_ROLE,
    VIEWS,
    CombatFact,
    Conflict,
    Contribution,
    FailedMatch,
    GoldMatch,
    GoldSnapshot,
    InvalidInput,
    Participant,
    PhaseSpan,
    Quality,
    ServingError,
    StaleWriter,
    StreamEvent,
    StreamSession,
    Team,
    Timeline,
    WindowContribution,
    canonical_state,
    connect,
    current,
    fetch,
    install,
    load_batch,
    publish_recent,
    publish_snapshot,
    read_ledger,
    reading,
    write_sessions,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
SIM_1 = "00000000-0000-4000-8000-00000000b001"
SIM_2 = "00000000-0000-4000-8000-00000000b002"
SIM_3 = "00000000-0000-4000-8000-00000000b003"
SIM_4 = "00000000-0000-4000-8000-00000000b004"
MATCHES_CONTRIB = Contribution("*", "matches", "*", 1)

_OFFSET = itertools.count(1)
_ZERO = Decimal(0)
_TOL = Decimal("1e-12")


class _InjectedCrash(RuntimeError):
    """Deterministic mid-transaction crash for rollback verification."""


def _rev(ch):
    return ch * 64 + "." + ch * 64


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


def _default_rosters(prefix="qa"):
    return [
        {
            "id": "r1",
            "team_id": 1,
            "rank": 1,
            "participants": [
                {"id": "p1", "account_id": f"account.{prefix}_t1_p1", "survival": 90.0}
            ],
        },
        {
            "id": "r2",
            "team_id": 2,
            "rank": 2,
            "participants": [
                {"id": "p2", "account_id": f"account.{prefix}_t2_p1", "survival": 70.0},
                {"id": "p3", "account_id": f"account.{prefix}_t2_p2", "survival": 90.0},
            ],
        },
    ]


def _make_match_doc(
    match_id,
    *,
    shard="steam",
    map_name="Erangel_Main",
    mode="squad-fpp",
    duration=90,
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
            if person.get("account_id") is not None:
                stats["playerId"] = person["account_id"]
            if person.get("survival") is not None:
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
                "matchType": "official",
                "duration": duration,
                "shardId": shard,
            },
        },
        "included": included,
    }


def _write_bronze_pair(
    data_root, shard, match_id, match_doc, telemetry_doc, *, telemetry_raw=None
):
    root = Path(data_root)
    match_raw = json.dumps(match_doc, separators=(",", ":")).encode("utf-8")
    if telemetry_raw is None:
        telemetry_raw = json.dumps(telemetry_doc, separators=(",", ":")).encode("utf-8")
    match_sha = hashlib.sha256(match_raw).hexdigest()
    tel_sha = hashlib.sha256(telemetry_raw).hexdigest()
    manifest = {
        "schema_version": 1,
        "shard": shard,
        "match_id": match_id,
        "fetched_at": "2026-12-01T00:05:00Z",
        "match_bytes": len(match_raw),
        "telemetry_bytes": len(telemetry_raw),
        "match_sha256": match_sha,
        "telemetry_sha256": tel_sha,
        "telemetry_verification": "asset_link",
        "status": "complete",
    }
    manifest_raw = (json.dumps(manifest, separators=(",", ":")) + "\n").encode("utf-8")
    for kind, content in (
        ("matches", match_raw),
        ("telemetry", telemetry_raw),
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


class _StreamFixture:
    """Independent Bronze + Kafka record builder feeding a real TASK-009 Ledger."""

    def __init__(
        self,
        root,
        match_id,
        telemetry,
        *,
        simulation_id=None,
        shard="steam",
        source_type="steam",
        tournament_id=None,
        map_name="Erangel_Main",
        mode="squad-fpp",
        rosters=None,
        snapshot_id=None,
    ):
        self.root = Path(root)
        self.match_id = match_id
        self.telemetry = telemetry
        self.simulation_id = simulation_id
        self.shard = shard
        self.source_type = source_type
        self.tournament_id = tournament_id
        self.match_doc = _make_match_doc(
            match_id, shard=shard, map_name=map_name, mode=mode, rosters=rosters
        )
        self.digests = _write_bronze_pair(
            self.root / "data", shard, match_id, self.match_doc, telemetry
        )
        self.revision = self.digests["revision"]
        self.snapshot_id = snapshot_id or f"snap-{shard}-{match_id}-{self.revision[:8]}"
        entry = {
            "shard": shard,
            "match_id": match_id,
            "source_type": source_type,
            "tournament_id": tournament_id,
            "match_sha256": self.digests["match_sha256"],
            "telemetry_sha256": self.digests["telemetry_sha256"],
        }
        _write_frozen_manifest(self.root / "manifests", self.snapshot_id, [entry])

    def _key(self):
        return json.dumps(
            [self.simulation_id, self.shard, self.match_id], separators=(",", ":")
        ).encode("utf-8")

    def _headers(self):
        return [
            ("snapshot_id", self.snapshot_id.encode("ascii")),
            ("revision", self.revision.encode("ascii")),
        ]

    def _row(self, doc):
        return {
            "topic": "qa.task010",
            "partition": 0,
            "offset": next(_OFFSET),
            "key": self._key(),
            "value": json.dumps(doc, separators=(",", ":")).encode("utf-8"),
            "headers": self._headers(),
        }

    def event_rows(self, *indices):
        chosen = indices or tuple(range(len(self.telemetry)))
        live = self.simulation_id is None
        rows = []
        for idx in chosen:
            raw = self.telemetry[idx]
            doc = {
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
                "simulation_time": None if live else "2026-12-29T00:00:00Z",
                "playback_speed": None if live else 30.0,
                "ingestion_time": "2026-12-29T00:00:00Z",
            }
            rows.append(self._row(doc))
        return rows

    def control_rows(self):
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


def _gold_match(
    match_id,
    damage,
    rev_char="a",
    *,
    shard="steam",
    source_type="steam",
    tournament_id=None,
    map_name="Erangel_Main",
    mode="squad-fpp",
    hits=1,
    kills=0,
    phase="1",
    roster_valid=True,
    **extra,
):
    contribs = [MATCHES_CONTRIB]
    if roster_valid and hits > 0:
        contribs.append(Contribution(phase, "team_damage", "1", hits, Decimal(damage)))
    if roster_valid and kills > 0:
        contribs.append(Contribution(phase, "team_kills", "1", kills, None))
    return GoldMatch(
        shard=shard,
        match_id=match_id,
        revision=_rev(rev_char),
        contributions=tuple(contribs),
        source_type=source_type,
        tournament_id=tournament_id,
        map=map_name,
        mode=mode,
        roster_valid=roster_valid,
        **extra,
    )


def _past_match(
    match_id,
    day,
    damage,
    *,
    late_damage=None,
    shard="steam",
    map_name="Erangel_Main",
    mode="squad-fpp",
    phase_begin=10,
    phase_end=90,
    hit_s=30,
    start_at=None,
    end_at=None,
    roster_valid=True,
    include_timeline=True,
    phases=None,
    rev_char="a",
):
    s_at = start_at or f"2026-12-{day:02d}T00:00:00Z"
    e_at = end_at or f"2026-12-{day:02d}T00:01:30Z"
    facts = []
    if damage is not None and damage > 0:
        facts.append(CombatFact(5, "hit", Decimal(hit_s), "1", "1", Decimal(damage)))
    if late_damage is not None and late_damage > 0:
        facts.append(CombatFact(6, "hit", Decimal(80), "1", "1", Decimal(late_damage)))
    contribs = [MATCHES_CONTRIB]
    if facts and roster_valid:
        contribs.append(
            Contribution(
                "1",
                "team_damage",
                "1",
                len(facts),
                sum((f.damage for f in facts), _ZERO),
            )
        )
    timeline = None
    if include_timeline and roster_valid:
        spans = (
            phases
            if phases is not None
            else (PhaseSpan("1", Decimal(phase_begin), Decimal(phase_end)),)
        )
        timeline = Timeline(tuple(facts), spans)
    return GoldMatch(
        shard=shard,
        match_id=match_id,
        revision=_rev(rev_char),
        contributions=tuple(contribs),
        source_type="steam" if shard == "steam" else "unknown",
        map=map_name,
        mode=mode,
        roster_valid=roster_valid,
        start_at=s_at if include_timeline else None,
        end_at=e_at if include_timeline else None,
        timeline=timeline,
    )


def _make_session(
    match_id="m-live",
    *,
    damage=7,
    rev_char="a",
    simulation_id="",
    shard="steam",
    source_type="steam",
    map_name="Erangel_Main",
    mode="squad-fpp",
    status="complete",
    version=1,
    phase_begin_s=10,
    hit_s=30,
    last_s=50,
    phase="1",
    roster_valid=True,
    start_at="2026-12-02T00:00:00Z",
    extra_events=(),
    extra_contribs=(),
    teams=("1", "2"),
    definition=DEFINITION,
    reason=None,
):
    def at(sec):
        return _utc("2026-12-02", sec)

    events = [
        StreamEvent(0, "LogMatchStart", at(0), "d0"),
        StreamEvent(1, "LogPhaseChange", at(phase_begin_s), "d1", phase),
    ]
    contribs = [
        WindowContribution(0, "unknown", "events", "LogMatchStart", 1),
    ]
    phase_ev_count = 1
    if roster_valid and damage is not None and damage > 0:
        events.append(
            StreamEvent(
                2,
                "LogPlayerTakeDamage",
                at(hit_s),
                "d2",
                phase,
                "hit",
                "1",
                "2",
                Decimal(damage),
            )
        )
        phase_ev_count += 1
        contribs.append(WindowContribution(0, phase, "hits", "1", 1, Decimal(damage)))
    events.append(StreamEvent(3, "LogPlayerPosition", at(last_s), "d3", phase))
    phase_ev_count += 1
    contribs.append(WindowContribution(0, phase, "events", "other", phase_ev_count))
    events.extend(extra_events)
    contribs.extend(extra_contribs)
    return StreamSession(
        shard=shard,
        match_id=match_id,
        revision=_rev(rev_char),
        status=status,
        events=tuple(events),
        contributions=tuple(contribs),
        simulation_id=simulation_id,
        source_type=source_type,
        map=map_name,
        mode=mode,
        roster_valid=roster_valid,
        reason=reason,
        version=version,
        start_at=start_at,
        teams=teams,
        definition=definition,
    )


def _snapshot_match_date(match):
    for text in (match.start_at, match.created_at):
        if text is not None:
            return text[:10]
    return None


def _oracle_views(snapshot):
    """Independent Python oracle computed directly from a GoldSnapshot per contract."""
    overview = {}
    for m in snapshot.matches:
        ckey = (
            m.source_type,
            m.tournament_id,
            m.shard,
            m.map,
            m.mode,
            _snapshot_match_date(m),
        )
        rec = overview.setdefault(
            ckey,
            {
                "match_count": 0,
                "roster_valid_count": 0,
                "event_index_vals": [],
                "source_bytes_vals": [],
                "participant_count": 0,
                "missing_player_key": 0,
                "human_count": 0,
                "bot_count": 0,
                "unknown_kind_count": 0,
            },
        )
        rec["match_count"] += 1
        rec["roster_valid_count"] += int(m.roster_valid)
        ev_inputs = [q.input_count for q in m.quality if q.feature == "event"]
        if ev_inputs:
            rec["event_index_vals"].append(sum(ev_inputs))
        if m.source_bytes is not None:
            rec["source_bytes_vals"].append(m.source_bytes)
        rec["participant_count"] += len(m.participants)
        rec["missing_player_key"] += sum(p.player_key is None for p in m.participants)
        rec["human_count"] += sum(p.kind == "human" for p in m.participants)
        rec["bot_count"] += sum(p.kind == "bot" for p in m.participants)
        rec["unknown_kind_count"] += sum(
            p.kind not in ("human", "bot") for p in m.participants
        )

    overview_expected = {}
    for ckey, rec in overview.items():
        overview_expected[ckey] = {
            "match_count": rec["match_count"],
            "roster_valid_count": rec["roster_valid_count"],
            "event_index_count": (
                sum(rec["event_index_vals"]) if rec["event_index_vals"] else None
            ),
            "source_bytes": (
                sum(rec["source_bytes_vals"]) if rec["source_bytes_vals"] else None
            ),
            "participant_count": rec["participant_count"],
            "missing_player_key": rec["missing_player_key"],
            "human_count": rec["human_count"],
            "bot_count": rec["bot_count"],
            "unknown_kind_count": rec["unknown_kind_count"],
        }

    quality_expected = {}
    for m in snapshot.matches:
        for q in m.quality:
            rate = (
                Decimal(q.accepted_count) / Decimal(q.input_count)
                if q.input_count > 0
                else None
            )
            quality_expected[(m.shard, m.match_id, q.feature, q.event_type)] = {
                "eligible": q.eligible,
                "input_count": q.input_count,
                "accepted_count": q.accepted_count,
                "rejected_count": q.rejected_count,
                "accepted_rate": rate,
            }

    failures_expected = {
        (f.shard, f.match_id): (f.stage, f.reason) for f in snapshot.failed
    }

    # Expand available contributions into phase and "*" rollup levels.
    combat_acc = defaultdict(
        lambda: {
            "matches": set(),
            "eligible": set(),
            "hits": 0,
            "kills": 0,
            "damage": _ZERO,
            "unusable_hits": 0,
            "observed_hits": 0,
            "observed_s_vals": [],
        }
    )
    weapon_acc = defaultdict(
        lambda: {"matches": set(), "hits": 0, "kills": 0, "damage": _ZERO}
    )
    dist_acc = defaultdict(lambda: {"matches": set(), "n": 0, "values": []})
    dist_metrics = {
        "survival",
        "damage_histogram",
        "damage_by_distance",
        "hits_by_kind",
        "kill_location",
        "death_location",
    }

    for m in snapshot.matches:
        cohort = (
            m.source_type,
            m.tournament_id,
            m.shard,
            m.map,
            m.mode,
            _snapshot_match_date(m),
        )
        for c in m.contributions:
            if c.status != "available":
                continue
            levels = ("*",) if c.phase == "*" else (c.phase, "*")
            for lv in levels:
                if c.metric in (
                    "matches",
                    "team_damage",
                    "team_kills",
                    "combat_hits",
                    "combat_density",
                ):
                    acc = combat_acc[cohort + (lv,)]
                    acc["matches"].add(m.match_id)
                    if m.roster_valid:
                        acc["eligible"].add(m.match_id)
                    if c.metric == "team_damage":
                        acc["hits"] += c.n
                        acc["damage"] += c.value
                    elif c.metric == "team_kills":
                        acc["kills"] += c.n
                    elif c.metric == "combat_hits" and c.dimension == "missing":
                        acc["unusable_hits"] += c.n
                    elif (
                        c.metric == "combat_density"
                        and c.dimension == "observed"
                        and m.roster_valid
                    ):
                        acc["observed_hits"] += c.n
                        if c.value is not None:
                            acc["observed_s_vals"].append(c.value)
                elif c.metric in ("weapon_hits", "weapon_kills"):
                    acc = weapon_acc[cohort + (lv, c.dimension)]
                    acc["matches"].add(m.match_id)
                    if c.metric == "weapon_hits":
                        acc["hits"] += c.n
                        acc["damage"] += c.value
                    else:
                        acc["kills"] += c.n
                elif c.metric in dist_metrics:
                    acc = dist_acc[cohort + (lv, c.metric, c.dimension)]
                    acc["matches"].add(m.match_id)
                    acc["n"] += c.n
                    if c.value is not None:
                        acc["values"].append(c.value)

    combat_expected = {}
    for key, acc in combat_acc.items():
        mc = len(acc["matches"])
        ec = len(acc["eligible"])
        obs_s = sum(acc["observed_s_vals"], _ZERO) if acc["observed_s_vals"] else None
        combat_expected[key] = {
            "match_count": mc,
            "eligible_count": ec,
            "missing_count": mc - ec,
            "hits": acc["hits"] if ec > 0 else None,
            "kills": acc["kills"] if ec > 0 else None,
            "damage": acc["damage"] if ec > 0 else None,
            "damage_per_hit": (
                acc["damage"] / Decimal(acc["hits"]) if acc["hits"] > 0 else None
            ),
            "unusable_hits": acc["unusable_hits"],
            "observed_hits": acc["observed_hits"],
            "observed_s": obs_s,
            "hits_per_minute": (
                Decimal(acc["observed_hits"] * 60) / obs_s
                if obs_s is not None and obs_s != 0
                else None
            ),
        }

    known_hits_by_cohort = defaultdict(int)
    known_kills_by_cohort = defaultdict(int)
    for key, acc in weapon_acc.items():
        if key[-1] != "unknown":
            known_hits_by_cohort[key[:-1]] += acc["hits"]
            known_kills_by_cohort[key[:-1]] += acc["kills"]

    weapon_expected = {}
    for key, acc in weapon_acc.items():
        wid = key[-1]
        kh = known_hits_by_cohort[key[:-1]]
        kk = known_kills_by_cohort[key[:-1]]
        weapon_expected[key] = {
            "match_count": len(acc["matches"]),
            "hits": acc["hits"],
            "kills": acc["kills"],
            "damage": acc["damage"],
            "known_hits": kh,
            "known_kills": kk,
            "hit_share": (
                Decimal(acc["hits"]) / Decimal(kh)
                if wid != "unknown" and kh > 0
                else None
            ),
            "kill_share": (
                Decimal(acc["kills"]) / Decimal(kk)
                if wid != "unknown" and kk > 0
                else None
            ),
        }

    known_n_by_cohort = defaultdict(int)
    for key, acc in dist_acc.items():
        if key[-1] != "unknown":
            known_n_by_cohort[key[:-1]] += acc["n"]

    dist_expected = {}
    for key, acc in dist_acc.items():
        dim = key[-1]
        kn = known_n_by_cohort[key[:-1]]
        val = sum(acc["values"], _ZERO) if acc["values"] else None
        dist_expected[key] = {
            "match_count": len(acc["matches"]),
            "n": acc["n"],
            "value": val,
            "average": (
                val / Decimal(acc["n"])
                if val is not None and acc["n"] > 0
                else None
            ),
            "known_n": kn,
            "share": (
                Decimal(acc["n"]) / Decimal(kn)
                if dim != "unknown" and kn > 0
                else None
            ),
        }

    tournament_expected = {}
    for m in snapshot.matches:
        if m.source_type != "tournament" or m.tournament_id is None:
            continue
        kills_by_team = defaultdict(int)
        dmg_by_team = defaultdict(lambda: _ZERO)
        for c in m.contributions:
            if c.metric == "team_kills":
                kills_by_team[c.dimension] += c.n
            elif c.metric == "team_damage":
                dmg_by_team[c.dimension] += c.value
        for t in m.teams:
            tournament_expected[(m.tournament_id, m.shard, m.match_id, t.team_id)] = {
                "rank": t.rank,
                "kills": kills_by_team[t.team_id] if m.roster_valid else None,
                "damage": dmg_by_team[t.team_id] if m.roster_valid else None,
            }

    return {
        "overview": overview_expected,
        "overview_quality": quality_expected,
        "overview_failures": failures_expected,
        "history_combat": combat_expected,
        "history_weapons": weapon_expected,
        "history_distribution": dist_expected,
        "tournament": tournament_expected,
    }


class TestTask010ServingAcceptance(unittest.TestCase):
    """Independent QA acceptance tests covering AC1-AC4, F010-F012, R01-R06, concurrency, and RBAC."""

    @classmethod
    def setUpClass(cls):
        cls._evidence = {
            "suite": "TASK-010-QA",
            "ac1_f010_before_after_equal": False,
            "ac1_two_shards_distinct_m": 0,
            "ac2_rollbacks_verified": 0,
            "ac2_stale_writers_blocked": 0,
            "ac2_two_readers_isolated": False,
            "ac2_revision_replace_total": None,
            "ac3_sim_sessions_isolated": 0,
            "ac3_canonical_invariant": False,
            "ac3_rbac_denied_ops": 0,
            "ac4_oracle_view_diffs": None,
            "ac4_f012_baseline_n": None,
            "ac4_f012_baseline_damage": None,
            "ac4_insufficient_n_null": False,
            "r01_failed_keep_and_fix_totals": None,
            "r01_reject_cases_verified": 0,
            "r02_no_cutoff_pinned": False,
            "r03_stale_versions_blocked": 0,
            "r04_cumulative_n_vs_window_n": None,
            "r05_null_ts_batch_published": False,
            "r05_missing_phase_baseline_n": None,
            "r05_clean_only_baseline_n": None,
            "r06_repro_after_marker_excluded": False,
            "r06_same_ts_before_after_damage": None,
            "r06_window_rate_and_delta": None,
            "r06_match_end_vs_zero_len_n": None,
            "real_data": "NOT RUN",
        }

    @classmethod
    def tearDownClass(cls):
        print("EVIDENCE", json.dumps(cls._evidence, sort_keys=True), flush=True)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="wwdm-qa010-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

        admin = connect()
        self.addCleanup(admin.close)
        dbname = "wwdm_qa010_" + uuid.uuid4().hex
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(dbname)))
        self.addCleanup(
            admin.execute,
            sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(dbname)),
        )
        self.dsn = conninfo.make_conninfo(os.environ["WWDM_PG_DSN"], dbname=dbname)
        self.conn = self._connect()
        install(self.conn)

    def _connect(self):
        conn = connect(self.dsn)
        self.addCleanup(conn.close)
        return conn

    def _publish(
        self,
        snapshot_id,
        *matches,
        failed=(),
        metric_version="spark_batch_v1",
        definition=DEFINITION,
    ):
        gen = current(self.conn)["generation"]
        snap = GoldSnapshot(
            snapshot_id,
            metric_version,
            tuple(matches),
            failed=tuple(failed),
            definition=definition,
        )
        return publish_snapshot(self.conn, snap, expected_generation=gen)

    def _run_ledger(self, mode, fixture, *, duplicate_indices=(), playback_speeds=None):
        db_path = self.root / f"ledger-{uuid.uuid4().hex}" / "ledger.db"
        rows = fixture.event_rows() + fixture.control_rows()
        if duplicate_indices:
            rows = rows + fixture.event_rows(*duplicate_indices)
        with Ledger(
            db_path,
            mode,
            data_root=self.root / "data",
            manifest_dir=self.root / "manifests",
        ) as ledger:
            ledger.process(rows)
        return list(read_ledger(db_path, mode, playback_speeds=playback_speeds))

    def _full_canonical_digest(self, conn=None):
        """Independent logical checksum across all canonical serving views."""
        c = conn or self.conn
        digest = hashlib.sha256()
        canonical_views = (
            "current_snapshot",
            "historical",
            "recent",
            "unified",
            "unified_totals",
            "pending",
            "overview",
            "overview_participants",
            "overview_quality",
            "overview_failures",
            "history_combat",
            "history_weapons",
            "history_distribution",
            "tournament",
        )
        with reading(c):
            for view in canonical_views:
                digest.update((view + "\n").encode("ascii"))
                for row in fetch(c, view):
                    normalized = {
                        k: (
                            format(v.normalize(), "f")
                            if isinstance(v, Decimal)
                            else str(v) if v is not None else None
                        )
                        for k, v in row.items()
                        if k != "published_at"
                    }
                    digest.update(
                        (json.dumps(normalized, sort_keys=True) + "\n").encode("utf-8")
                    )
        return digest.hexdigest()

    def _assert_close_or_equal(self, actual, expected, msg=""):
        if expected is None:
            self.assertIsNone(actual, msg=msg)
        elif isinstance(expected, Decimal):
            self.assertIsNotNone(actual, msg=msg)
            self.assertLessEqual(abs(Decimal(actual) - expected), _TOL, msg=msg)
        else:
            self.assertEqual(actual, expected, msg=msg)

    def _assert_views_match_oracle(self, snapshot):
        oracle = _oracle_views(snapshot)
        diffs = 0

        # overview
        ov_rows = {
            (
                r["source_type"],
                r["tournament_id"],
                r["shard"],
                r["map"],
                r["mode"],
                str(r["match_date"]) if r["match_date"] is not None else None,
            ): r
            for r in fetch(self.conn, "overview")
        }
        self.assertEqual(set(ov_rows), set(oracle["overview"]))
        for k, exp in oracle["overview"].items():
            for col, val in exp.items():
                self._assert_close_or_equal(ov_rows[k][col], val, f"overview {k}.{col}")

        # overview_quality
        oq_rows = {
            (r["shard"], r["match_id"], r["feature"], r["event_type"]): r
            for r in fetch(self.conn, "overview_quality")
        }
        self.assertEqual(set(oq_rows), set(oracle["overview_quality"]))
        for k, exp in oracle["overview_quality"].items():
            for col, val in exp.items():
                self._assert_close_or_equal(
                    oq_rows[k][col], val, f"overview_quality {k}.{col}"
                )

        # overview_failures
        of_rows = {
            (r["shard"], r["match_id"]): (r["stage"], r["reason"])
            for r in fetch(self.conn, "overview_failures")
        }
        self.assertEqual(of_rows, oracle["overview_failures"])

        # history_combat
        hc_rows = {
            (
                r["source_type"],
                r["tournament_id"],
                r["shard"],
                r["map"],
                r["mode"],
                str(r["match_date"]) if r["match_date"] is not None else None,
                r["phase"],
            ): r
            for r in fetch(self.conn, "history_combat")
        }
        self.assertEqual(set(hc_rows), set(oracle["history_combat"]))
        for k, exp in oracle["history_combat"].items():
            for col, val in exp.items():
                self._assert_close_or_equal(
                    hc_rows[k][col], val, f"history_combat {k}.{col}"
                )

        # history_weapons
        hw_rows = {
            (
                r["source_type"],
                r["tournament_id"],
                r["shard"],
                r["map"],
                r["mode"],
                str(r["match_date"]) if r["match_date"] is not None else None,
                r["phase"],
                r["weapon_id"],
            ): r
            for r in fetch(self.conn, "history_weapons")
        }
        self.assertEqual(set(hw_rows), set(oracle["history_weapons"]))
        for k, exp in oracle["history_weapons"].items():
            for col, val in exp.items():
                self._assert_close_or_equal(
                    hw_rows[k][col], val, f"history_weapons {k}.{col}"
                )

        # history_distribution
        hd_rows = {
            (
                r["source_type"],
                r["tournament_id"],
                r["shard"],
                r["map"],
                r["mode"],
                str(r["match_date"]) if r["match_date"] is not None else None,
                r["phase"],
                r["metric"],
                r["dimension"],
            ): r
            for r in fetch(self.conn, "history_distribution")
        }
        self.assertEqual(set(hd_rows), set(oracle["history_distribution"]))
        for k, exp in oracle["history_distribution"].items():
            for col, val in exp.items():
                self._assert_close_or_equal(
                    hd_rows[k][col], val, f"history_distribution {k}.{col}"
                )

        # tournament
        tr_rows = {
            (r["tournament_id"], r["shard"], r["match_id"], r["team_id"]): r
            for r in fetch(self.conn, "tournament")
        }
        self.assertEqual(set(tr_rows), set(oracle["tournament"]))
        for k, exp in oracle["tournament"].items():
            for col, val in exp.items():
                self._assert_close_or_equal(tr_rows[k][col], val, f"tournament {k}.{col}")

        return diffs

    # ------------------------------------------------------------------
    # AC1: F010 coverage transition, retries, two shards, path A revisions
    # ------------------------------------------------------------------

    def test_ac1_f010_coverage_transition_and_retries(self):
        p1 = _actor(1, "account.qa_t1_p1", 0)
        p2 = _actor(2, "account.qa_t2_p1", 3000)
        m1_tel = [
            {"_T": "LogMatchStart", "_D": _utc("2026-12-01", 0)},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 1},
            {
                "_T": "LogPlayerTakeDamage",
                "_D": _utc("2026-12-01", 20),
                "attacker": p1,
                "victim": p2,
                "damage": 10,
                "damageTypeCategory": "Damage_Gun",
                "damageCauserName": "WeapAK47_C",
            },
            {"_T": "LogMatchEnd", "_D": _utc("2026-12-01", 90)},
        ]
        m2_tel = [
            {"_T": "LogMatchStart", "_D": _utc("2026-12-01", 0)},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 1},
            {
                "_T": "LogPlayerTakeDamage",
                "_D": _utc("2026-12-01", 20),
                "attacker": p1,
                "victim": p2,
                "damage": 10,
                "damageTypeCategory": "Damage_Gun",
                "damageCauserName": "WeapHK416_C",
            },
            {
                "_T": "LogPlayerTakeDamage",
                "_D": _utc("2026-12-01", 30),
                "attacker": p1,
                "victim": p2,
                "damage": 10,
                "damageTypeCategory": "Damage_Gun",
                "damageCauserName": "WeapHK416_C",
            },
            {"_T": "LogMatchEnd", "_D": _utc("2026-12-01", 90)},
        ]

        fx_m1 = _StreamFixture(self.root, "m1", m1_tel, simulation_id=None)
        fx_m2 = _StreamFixture(self.root, "m2", m2_tel, simulation_id=None)

        # S1 covers M1 (10 damage).
        m1_gold = dataclasses.replace(
            _gold_match("m1", 10, hits=1), revision=fx_m1.revision
        )
        self._publish("S1", m1_gold)
        st = canonical_state(self.conn)
        self.assertEqual((st["match_count"], st["hits"], st["damage"]), (1, 1, Decimal(10)))

        # Path A ingests M2 (20 damage) + duplicate events + full retry + replay of already-covered M1.
        s_m2 = self._run_ledger(INCREMENTAL, fx_m2, duplicate_indices=(2, 3))
        s_m1 = self._run_ledger(INCREMENTAL, fx_m1)
        for _ in range(3):
            publish_recent(self.conn, s_m2)
            publish_recent(self.conn, s_m1)
            st = canonical_state(self.conn)
            self.assertEqual(
                (st["match_count"], st["hits"], st["damage"]), (2, 3, Decimal(30))
            )

        self.assertEqual({r["match_id"] for r in fetch(self.conn, "recent")}, {"m2"})
        self.assertEqual(fetch(self.conn, "pending"), [])
        totals_before = [
            {k: v for k, v in r.items() if k != "generation"}
            for r in fetch(self.conn, "unified_totals")
        ]

        # Coverage transition: S2 covers both M1 and M2.
        m2_gold = dataclasses.replace(
            _gold_match("m2", 20, hits=2), revision=fx_m2.revision
        )
        self._publish("S2", m1_gold, m2_gold)
        self.assertEqual(fetch(self.conn, "recent"), [])
        totals_after = [
            {k: v for k, v in r.items() if k != "generation"}
            for r in fetch(self.conn, "unified_totals")
        ]
        self.assertEqual(totals_before, totals_after)
        self.assertEqual(
            (canonical_state(self.conn)["match_count"], canonical_state(self.conn)["damage"]),
            (2, Decimal(30)),
        )

        # Retrying A after S2 publish must not inflate totals or repopulate recent.
        publish_recent(self.conn, s_m2)
        self.assertEqual(fetch(self.conn, "recent"), [])
        self.assertEqual(
            (canonical_state(self.conn)["match_count"], canonical_state(self.conn)["damage"]),
            (2, Decimal(30)),
        )
        self.__class__._evidence["ac1_f010_before_after_equal"] = True

    def test_ac1_two_shards_same_match_id(self):
        # QA-01: Isolated DB so F010 matches do not re-enter recent on coverage switch.
        # Independent counterexample (F007): two shards sharing match_id "m-shared" -> distinct M = 2.
        self._publish("S1-steam-only", _gold_match("m-shared", 10, shard="steam"))
        st_one = canonical_state(self.conn)
        self.assertEqual((st_one["match_count"], st_one["damage"]), (1, Decimal(10)))

        publish_recent(
            self.conn,
            [
                _make_session(
                    "m-shared",
                    damage=20,
                    shard="kakao",
                    source_type="unknown",
                    rev_char="b",
                )
            ],
        )
        recent_keys = {(r["shard"], r["match_id"]) for r in fetch(self.conn, "recent")}
        self.assertEqual(recent_keys, {("kakao", "m-shared")})
        st_two = canonical_state(self.conn)
        self.assertEqual((st_two["match_count"], st_two["damage"]), (2, Decimal(30)))

        self._publish(
            "S2-both-shards",
            _gold_match("m-shared", 10, shard="steam"),
            _gold_match("m-shared", 20, shard="kakao", source_type="unknown", rev_char="b"),
        )
        self.assertEqual(fetch(self.conn, "recent"), [])
        st_two_after = canonical_state(self.conn)
        self.assertEqual(
            (st_two_after["match_count"], st_two_after["damage"]), (2, Decimal(30))
        )
        self.__class__._evidence["ac1_two_shards_distinct_m"] = st_two_after["match_count"]

    def test_ac1_path_a_incomplete_and_multi_revision_atomic_switch(self):
        # Open session does not enter recent.
        publish_recent(
            self.conn,
            [_make_session("m-a", damage=20, rev_char="a", status="open", reason="missing_MatchEnd")],
        )
        self.assertEqual(fetch(self.conn, "recent"), [])
        self.assertEqual(canonical_state(self.conn)["match_count"], 0)

        # Complete rev1 enters recent with damage 20.
        publish_recent(self.conn, [_make_session("m-a", damage=20, rev_char="a")])
        self.assertEqual(
            (canonical_state(self.conn)["match_count"], canonical_state(self.conn)["damage"]),
            (1, Decimal(20)),
        )

        # Newer rev2 starts open: rev1 stays active in recent (not erased, not merged).
        publish_recent(
            self.conn,
            [_make_session("m-a", damage=15, rev_char="b", status="open", reason="in_flight")],
        )
        self.assertEqual(
            (canonical_state(self.conn)["match_count"], canonical_state(self.conn)["damage"]),
            (1, Decimal(20)),
        )

        # Rev2 completes: atomically replaces rev1 (15, NOT 20+15=35).
        publish_recent(self.conn, [_make_session("m-a", damage=15, rev_char="b")])
        self.assertEqual(
            (canonical_state(self.conn)["match_count"], canonical_state(self.conn)["damage"]),
            (1, Decimal(15)),
        )
        self.assertEqual(
            {r["revision"] for r in fetch(self.conn, "recent")}, {_rev("b")}
        )

        # Late retry of older rev1 does not overwrite rev2 or increase total.
        publish_recent(self.conn, [_make_session("m-a", damage=20, rev_char="a")])
        self.assertEqual(
            (canonical_state(self.conn)["match_count"], canonical_state(self.conn)["damage"]),
            (1, Decimal(15)),
        )

    # ------------------------------------------------------------------
    # AC2: Rollback on crash, concurrent readers & stale writer, revision fix, R01
    # ------------------------------------------------------------------

    def test_ac2_mid_publish_rollback_stale_writer_two_readers_and_revision_fix(self):
        s1_matches = (_gold_match("m1", 10, "a"), _gold_match("m2", 20, "b"))
        s1 = GoldSnapshot("S1", "spark_batch_v1", s1_matches)
        res1 = publish_snapshot(self.conn, s1, expected_generation=0)
        self.assertEqual((res1.generation, res1.reused), (1, False))

        # Idempotent retry of active snapshot returns reused=True without advancing generation.
        res1_retry = publish_snapshot(self.conn, s1, expected_generation=0)
        self.assertEqual((res1_retry.generation, res1_retry.reused), (1, True))

        # Same (snapshot_id, metric_version) with altered content raises Conflict.
        with self.assertRaises(Conflict):
            publish_snapshot(
                self.conn,
                GoldSnapshot("S1", "spark_batch_v1", (_gold_match("m1", 99, "a"),)),
                expected_generation=1,
            )

        digest_g1 = self._full_canonical_digest()
        state_g1 = canonical_state(self.conn)

        # Mid-publish failures at "loaded" and "switched" roll back completely.
        s2_candidate = GoldSnapshot(
            "S2-abort",
            "spark_batch_v1",
            (_gold_match("m1", 10, "a"), _gold_match("m2", 15, "c"), _gold_match("m3", 5, "d")),
        )
        rollbacks = 0
        for crash_step in ("loaded", "switched"):
            def _boom(step, target=crash_step):
                if step == target:
                    raise _InjectedCrash(f"injected crash at {step}")

            with self.subTest(crash_step=crash_step), self.assertRaises(_InjectedCrash):
                publish_snapshot(
                    self.conn, s2_candidate, expected_generation=1, after_write=_boom
                )
            self.assertEqual(current(self.conn)["generation"], 1)
            self.assertEqual(canonical_state(self.conn), state_g1)
            self.assertEqual(self._full_canonical_digest(), digest_g1)
            self.assertEqual(
                self.conn.execute("SELECT count(*) FROM serving.snapshots").fetchone()[0], 1
            )
            self._assert_views_match_oracle(s1)
            rollbacks += 1

        # Mid-publish crash on Path A rolls back without changing recent or totals.
        publish_recent(self.conn, [_make_session("m-rec", damage=4, rev_char="a")])
        before_recent_crash = canonical_state(self.conn)
        with self.assertRaises(_InjectedCrash):
            publish_recent(
                self.conn,
                [_make_session("m-rec", damage=99, rev_char="b")],
                after_write=lambda step: (_ for _ in ()).throw(_InjectedCrash(step)),
            )
        self.assertEqual(canonical_state(self.conn), before_recent_crash)
        rollbacks += 1
        self.__class__._evidence["ac2_rollbacks_verified"] = rollbacks

        # Revision correction for covered match M2:
        # Path A reports new rev "c" (damage=15) while S1 covers rev "b" (damage=20).
        # Unified MUST keep M2=20 (total 30 + 4 recent = 34) and mark M2 pending.
        publish_recent(self.conn, [_make_session("m2", damage=15, rev_char="c")])
        self.assertEqual(canonical_state(self.conn)["damage"], Decimal(34))
        pending_rows = fetch(self.conn, "pending")
        self.assertEqual(len(pending_rows), 1)
        self.assertEqual(
            (pending_rows[0]["match_id"], pending_rows[0]["covered_revision"], pending_rows[0]["pending_revision"]),
            ("m2", _rev("b"), _rev("c")),
        )

        # Two concurrent readers + two concurrent writers (stale writer contention on FOR UPDATE).
        conn_w1 = self._connect()
        conn_w2 = self._connect()
        conn_r1 = self._connect()
        conn_r2 = self._connect()

        s2_winner = GoldSnapshot(
            "S2-rev-fix",
            "spark_batch_v1",
            (_gold_match("m1", 10, "a"), _gold_match("m2", 15, "c")),
        )
        s2_loser = GoldSnapshot(
            "S2-stale-race",
            "spark_batch_v1",
            (_gold_match("m1", 10, "a"), _gold_match("m2", 99, "e")),
        )

        w1_loaded = threading.Event()
        release_w1 = threading.Event()
        w1_out = {}
        w2_out = {}

        def _run_w1():
            try:
                def _hook(step):
                    if step == "loaded":
                        w1_loaded.set()
                        if not release_w1.wait(timeout=15):
                            raise TimeoutError("w1 release timeout")

                w1_out["res"] = publish_snapshot(
                    conn_w1, s2_winner, expected_generation=1, after_write=_hook
                )
            except BaseException as exc:
                w1_out["err"] = exc

        def _run_w2():
            try:
                w2_out["res"] = publish_snapshot(
                    conn_w2, s2_loser, expected_generation=1
                )
            except BaseException as exc:
                w2_out["err"] = exc

        t1 = threading.Thread(target=_run_w1)
        t2 = threading.Thread(target=_run_w2)
        try:
            with reading(conn_r1):
                # Reader 1 sees complete generation 1 before writer 1 commits.
                r1_before = (
                    current(conn_r1)["generation"],
                    sum(r["damage"] for r in fetch(conn_r1, "unified_totals")),
                    len(fetch(conn_r1, "historical", metric="matches")),
                )
                self.assertEqual(r1_before, (1, Decimal(34), 2))

                t1.start()
                self.assertTrue(w1_loaded.wait(timeout=15), "writer 1 did not reach loaded hook")

                # While writer 1 holds FOR UPDATE with uncommitted S2 rows:
                # Reader 2 MUST still see complete generation 1 (never partial S2).
                r2_mid = (
                    current(conn_r2)["generation"],
                    canonical_state(conn_r2)["damage"],
                    len(fetch(conn_r2, "historical", metric="matches")),
                )
                self.assertEqual(r2_mid, (1, Decimal(34), 2))

                # Start competing writer 2 with the same base generation 1.
                t2.start()
                time.sleep(0.15)
                release_w1.set()
                t1.join(timeout=15)
                t2.join(timeout=15)

                self.assertNotIn("err", w1_out, msg=f"writer 1 failed: {w1_out.get('err')}")
                self.assertEqual(w1_out["res"].generation, 2)
                self.assertIsInstance(w2_out.get("err"), StaleWriter)

                # Reader 1 (still inside REPEATABLE READ) STILL sees complete generation 1.
                r1_after_commit = (
                    current(conn_r1)["generation"],
                    sum(r["damage"] for r in fetch(conn_r1, "unified_totals")),
                    len(fetch(conn_r1, "historical", metric="matches")),
                )
                self.assertEqual(r1_after_commit, (1, Decimal(34), 2))

                # Reader 2 (fresh read) sees complete generation 2: M2 replaced 20->15 (+4 recent = 29).
                r2_after = (
                    current(conn_r2)["generation"],
                    canonical_state(conn_r2)["damage"],
                    fetch(conn_r2, "pending"),
                )
                self.assertEqual(r2_after, (2, Decimal(29), []))
        finally:
            release_w1.set()
            if t1.is_alive():
                t1.join(timeout=5)
            if t2.is_alive():
                t2.join(timeout=5)

        # Reader 1 outside transaction now sees generation 2.
        self.assertEqual(current(conn_r1)["generation"], 2)
        self.assertEqual(canonical_state(conn_r1)["damage"], Decimal(29))

        # Sequential stale writer (expected_generation=1 when current is 2) is rejected.
        with self.assertRaises(StaleWriter):
            publish_snapshot(self.conn, s1, expected_generation=1)

        # Recovery switch back to S1 is allowed with current expected_generation=2,
        # then forward to S2-rev-fix with expected_generation=3.
        rec = publish_snapshot(self.conn, s1, expected_generation=2)
        self.assertEqual((rec.generation, rec.reused), (3, False))
        self.assertEqual(canonical_state(self.conn)["damage"], Decimal(34))
        fwd = publish_snapshot(self.conn, s2_winner, expected_generation=3)
        self.assertEqual((fwd.generation, fwd.reused), (4, False))
        self.assertEqual(
            self.conn.execute("SELECT count(*) FROM serving.snapshots").fetchone()[0], 2
        )

        # Historical-only check for {m1=10, m2=15}: total historical damage = 25.
        hist_damage = sum(
            r["value"] for r in fetch(self.conn, "historical", metric="team_damage")
        )
        self.assertEqual(hist_damage, Decimal(25))

        self.__class__._evidence["ac2_stale_writers_blocked"] = 2
        self.__class__._evidence["ac2_two_readers_isolated"] = True
        self.__class__._evidence["ac2_revision_replace_total"] = str(hist_damage)

    def test_ac2_r01_failed_revision_keeps_old_contribution_until_fixed(self):
        # R01 regression (streaming.md:49):
        # Preload S0 with M1=10 and M2 failed (before M2 is covered) to test loaded_before later.
        self._publish(
            "S0-preloaded-failed",
            _gold_match("m1", 10, "a"),
            failed=(FailedMatch("steam", "m2", "telemetry", "recompute_failed"),),
        )
        self.assertEqual(current(self.conn)["generation"], 1)

        # S1 covers M1=10 and M2=20 (total 30).
        self._publish("S1", _gold_match("m1", 10, "a"), _gold_match("m2", 20, "b"))
        st1 = canonical_state(self.conn)
        self.assertEqual((st1["match_count"], st1["hits"], st1["damage"]), (2, 2, Decimal(30)))
        self.assertEqual(fetch(self.conn, "pending"), [])

        # S2 has M1=10 and M2 in failed, with NO replacement recent for M2.
        # Must preserve M2's old contribution (total 30) and mark M2 pending until fixed.
        self._publish(
            "S2-m2-failed",
            _gold_match("m1", 10, "a"),
            failed=(FailedMatch("steam", "m2", "telemetry", "recompute_failed"),),
        )
        st2 = canonical_state(self.conn)
        self.assertEqual(current(self.conn)["generation"], 3)
        self.assertEqual(current(self.conn)["match_count"], 2)
        self.assertEqual((st2["match_count"], st2["hits"], st2["damage"]), (2, 2, Decimal(30)))
        self.assertEqual(fetch(self.conn, "recent"), [])
        pending = fetch(self.conn, "pending")
        self.assertEqual(len(pending), 1)
        self.assertEqual(
            (
                pending[0]["shard"],
                pending[0]["match_id"],
                pending[0]["covered_revision"],
                pending[0]["pending_revision"],
                pending[0]["pending_status"],
            ),
            ("steam", "m2", _rev("b"), None, "failed"),
        )
        self.assertEqual(
            [(r["shard"], r["match_id"], r["stage"], r["reason"]) for r in fetch(self.conn, "overview_failures")],
            [("steam", "m2", "telemetry", "recompute_failed")],
        )
        m2_hist_before = fetch(self.conn, "historical", match_id="m2", metric="team_damage")
        self.assertEqual([(r["revision"], r["value"]) for r in m2_hist_before], [(_rev("b"), Decimal(20))])

        # R01 / B01 boundaries: all three refusal cases MUST raise InvalidInput and keep generation & state.
        reject_cases = (
            ("metric_version", "S2-other-rule", {"metric_version": "spark_batch_v2"}),
            ("definition", "S2-other-def", {"definition": "other_rule_v99"}),
            ("loaded_before", "S0-preloaded-failed", {}),
        )
        verified_rejects = 0
        for case_name, snap_id, extra in reject_cases:
            with self.subTest(r01_reject=case_name):
                with self.assertRaises(InvalidInput):
                    self._publish(
                        snap_id,
                        _gold_match("m1", 10, "a"),
                        failed=(FailedMatch("steam", "m2", "telemetry", "recompute_failed"),),
                        **extra,
                    )
                self.assertEqual(current(self.conn)["generation"], 3)
                self.assertEqual(canonical_state(self.conn), st2)
                verified_rejects += 1

        # S3 succeeds with M2 revision fix (20 -> 15): total becomes 25 and pending clears.
        self._publish("S3-m2-fixed", _gold_match("m1", 10, "a"), _gold_match("m2", 15, "c"))
        st3 = canonical_state(self.conn)
        self.assertEqual((st3["match_count"], st3["hits"], st3["damage"]), (2, 2, Decimal(25)))
        self.assertEqual(fetch(self.conn, "pending"), [])
        self.assertEqual(fetch(self.conn, "overview_failures"), [])
        m2_hist_after = fetch(self.conn, "historical", match_id="m2", metric="team_damage")
        self.assertEqual([(r["revision"], r["value"]) for r in m2_hist_after], [(_rev("c"), Decimal(15))])

        self.__class__._evidence["r01_failed_keep_and_fix_totals"] = [
            str(st2["damage"]),
            str(st3["damage"]),
        ]
        self.__class__._evidence["r01_reject_cases_verified"] = verified_rejects

    # ------------------------------------------------------------------
    # AC3: Mode B replay invariance across sessions & RBAC write refusal
    # ------------------------------------------------------------------

    def test_ac3_simulation_two_sessions_invariance_and_rbac_enforcement(self):
        # Establish canonical state (F010 final: m1=10, m2=15 -> 2 matches, 25 damage).
        self._publish("S-canon", _gold_match("m1", 10, "a"), _gold_match("m2", 15, "c"))
        canon_before = canonical_state(self.conn)
        digest_before = self._full_canonical_digest()
        self.assertEqual((canon_before["match_count"], canon_before["damage"]), (2, Decimal(25)))

        # Mode B replays the same match M in two separate simulation sessions via real Ledger.
        p1 = _actor(1, "account.qa_t1_p1", 0)
        p2 = _actor(2, "account.qa_t2_p1", 3000)
        replay_tel = [
            {"_T": "LogMatchStart", "_D": _utc("2026-12-01", 0)},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 1},
            {
                "_T": "LogPlayerTakeDamage",
                "_D": _utc("2026-12-01", 20),
                "attacker": p1,
                "victim": p2,
                "damage": 15,
                "damageTypeCategory": "Damage_Gun",
                "damageCauserName": "WeapAK47_C",
            },
            {"_T": "LogPlayerKillV2", "_D": _utc("2026-12-01", 40), "killer": p1, "victim": p2},
            {"_T": "LogMatchEnd", "_D": _utc("2026-12-01", 90)},
        ]

        for sim_id, speed in ((SIM_1, 10.0), (SIM_2, 30.0)):
            fx = _StreamFixture(self.root, "m2", replay_tel, simulation_id=sim_id)
            sessions = self._run_ledger(
                SIMULATION,
                fx,
                duplicate_indices=(2, 3),
                playback_speeds={sim_id: speed},
            )
            # Replay writes twice per session to confirm idempotency.
            for _ in range(2):
                self.assertEqual(write_sessions(self.conn, sessions), 1)
                self.assertEqual(canonical_state(self.conn), canon_before)
                self.assertEqual(self._full_canonical_digest(), digest_before)

        sim_rows = fetch(self.conn, "session_view")
        self.assertEqual(
            [
                (r["simulation_id"], r["label"], r["status"], r["hits"], r["kills"], r["damage"], r["playback_speed"])
                for r in sim_rows
            ],
            [
                (SIM_1, "simulation", "complete", 1, 1, Decimal(15), 10.0),
                (SIM_2, "simulation", "complete", 1, 1, Decimal(15), 30.0),
            ],
        )

        # Simulation session is locked to its first revision.
        with self.assertRaises(Conflict):
            write_sessions(
                self.conn, [_make_session("m2", damage=15, rev_char="f", simulation_id=SIM_1)]
            )

        # API path guards reject cross-path writes and cross-mode ledger reads.
        with self.assertRaises(InvalidInput):
            write_sessions(self.conn, [_make_session("m2", simulation_id="")])
        with self.assertRaises(InvalidInput):
            publish_recent(self.conn, [_make_session("m2", simulation_id=SIM_1)])
        wrong_ledger = self.root / "wrong_mode" / "ledger.db"
        Ledger(
            wrong_ledger,
            SIMULATION,
            data_root=self.root / "data",
            manifest_dir=self.root / "manifests",
        ).close()
        with self.assertRaises(InvalidInput):
            list(read_ledger(wrong_ledger, INCREMENTAL))

        # QA-02 & QA-03: Pick a non-identity, non-generated updatable column for all 14 serving tables
        # so UPDATE hits privilege enforcement (InsufficientPrivilege), never GeneratedAlways.
        canonical_tables = [
            (tbl, col)
            for tbl, col in self.conn.execute(
                """
                SELECT t.tablename,
                       (
                           SELECT c.column_name
                           FROM information_schema.columns c
                           WHERE c.table_schema = t.schemaname
                             AND c.table_name = t.tablename
                             AND c.is_identity = 'NO'
                             AND c.is_generated = 'NEVER'
                             AND c.is_updatable = 'YES'
                           ORDER BY c.ordinal_position
                           LIMIT 1
                       ) AS updatable_col
                FROM pg_tables t
                WHERE t.schemaname = 'serving'
                ORDER BY t.tablename
                """
            ).fetchall()
        ]
        self.assertEqual(len(canonical_tables), 14)
        table_cols = dict(canonical_tables)
        self.assertNotEqual(table_cols["snapshots"], "load_id")

        sim_conn = self._connect()
        sim_conn.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(SIMULATION_ROLE)))
        # Can read active_snapshot for baseline pinning.
        self.assertEqual(
            sim_conn.execute("SELECT generation FROM serving.active_snapshot").fetchone()[0], 1
        )
        denied_ops = 0
        for tbl, updatable_col in canonical_tables:
            self.assertIsNotNone(updatable_col, msg=f"no updatable column for serving.{tbl}")
            ident = sql.Identifier("serving", tbl)
            col_ident = sql.Identifier(updatable_col)
            probes = (
                ("INSERT", sql.SQL("INSERT INTO {} DEFAULT VALUES").format(ident)),
                ("UPDATE", sql.SQL("UPDATE {} SET {} = {}").format(ident, col_ident, col_ident)),
                ("DELETE", sql.SQL("DELETE FROM {}").format(ident)),
                ("TRUNCATE", sql.SQL("TRUNCATE {} CASCADE").format(ident)),
            )
            for op, stmt in probes:
                with self.subTest(table=tbl, op=op):
                    with self.assertRaises(errors.InsufficientPrivilege):
                        sim_conn.execute(stmt)
                    denied_ops += 1

        with self.assertRaises(errors.InsufficientPrivilege):
            sim_conn.execute("CREATE TABLE serving.qa_illegal_probe (id integer)")
        denied_ops += 1
        self.assertEqual(denied_ops, len(canonical_tables) * 4 + 1)

        # Reader role can query every public view in VIEWS but cannot read base tables or write.
        reader_conn = self._connect()
        reader_conn.execute("SET ROLE wwdm_reader")
        for view in VIEWS:
            with self.subTest(reader_view=view):
                rows = fetch(reader_conn, view)
                self.assertIsInstance(rows, list)
        for forbidden in (
            "SELECT * FROM serving.contributions",
            "SELECT * FROM simulation.sessions",
            "DELETE FROM serving.coverage",
        ):
            with self.assertRaises(errors.InsufficientPrivilege):
                reader_conn.execute(forbidden)

        # Canonical state and logical checksum remain 100% invariant.
        self.assertEqual(canonical_state(self.conn), canon_before)
        self.assertEqual(self._full_canonical_digest(), digest_before)

        self.__class__._evidence["ac3_sim_sessions_isolated"] = len(sim_rows)
        self.__class__._evidence["ac3_canonical_invariant"] = True
        self.__class__._evidence["ac3_rbac_denied_ops"] = denied_ops

    # ------------------------------------------------------------------
    # AC4: Analytics views vs independent Python oracle, F012 baseline, R02-R06
    # ------------------------------------------------------------------

    def test_ac4_analytics_views_vs_independent_oracle_and_f011(self):
        m_s1 = GoldMatch(
            shard="steam",
            match_id="m-s1",
            revision=_rev("a"),
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            roster_valid=True,
            start_at="2026-12-01T00:00:00Z",
            end_at="2026-12-01T00:01:30Z",
            duration_s=90.0,
            source_bytes=1000,
            participants=(
                Participant("p1", "pk_shared", "1", "human", 60.0),
                Participant("p2", "pk_bot", "2", "bot", 30.0),
                Participant("p3", None, "2", "unknown", None),
            ),
            teams=(Team("1", 1), Team("2", 2)),
            quality=(
                Quality("event", "LogMatchStart", True, None, 1, 1, 0),
                Quality("event", "LogPlayerTakeDamage", True, None, 4, 3, 1),
                Quality("damage", "LogPlayerTakeDamage", True, None, 0, 0, 0),
            ),
            contributions=(
                MATCHES_CONTRIB,
                Contribution("1", "team_damage", "1", 3, Decimal("30")),
                Contribution("1", "team_damage", "2", 1, Decimal("10")),
                Contribution("1", "team_kills", "1", 1, None),
                Contribution("2", "team_damage", "1", 1, Decimal("20")),
                Contribution("1", "weapon_hits", "WeapAK47_C", 2, Decimal("20"), "[0,10)"),
                Contribution("1", "weapon_hits", "WeapAK47_C", 1, Decimal("10"), "[10,25)"),
                Contribution("1", "weapon_hits", "WeapM24_C", 1, Decimal("10"), "[50,100)"),
                Contribution("1", "weapon_hits", "unknown", 1, Decimal("5"), "[0,10)"),
                Contribution("1", "weapon_kills", "WeapAK47_C", 1, None, "[0,10)"),
                Contribution("2", "weapon_hits", "WeapM24_C", 1, Decimal("20"), "[50,100)"),
                Contribution("1", "damage_by_distance", "[0,10)", 2, Decimal("20")),
                Contribution("1", "damage_by_distance", "unknown", 1, Decimal("5")),
                Contribution("*", "survival", "[0,60)", 1, Decimal("30")),
                Contribution("*", "survival", "[60,300)", 1, Decimal("60")),
                Contribution("*", "survival", "unknown", 1, None),
                Contribution("1", "combat_density", "observed", 4, Decimal("60")),
                Contribution("2", "combat_density", "observed", 1, Decimal("30")),
                Contribution(
                    "*", "third_party", "*", None, None, status="unavailable", reason="rule_not_run"
                ),
            ),
        )
        m_s2 = GoldMatch(
            shard="steam",
            match_id="m-s2",
            revision=_rev("b"),
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            roster_valid=True,
            start_at="2026-12-01T01:00:00Z",
            end_at="2026-12-01T01:00:30Z",
            source_bytes=500,
            participants=(Participant("q1", "pk_shared", "1", "human", 90.0),),
            contributions=(
                MATCHES_CONTRIB,
                Contribution("1", "combat_density", "observed", 0, Decimal("30")),
            ),
        )
        # F011 & F007: same match_id and same player_key on another shard, zero kills -> kill_share NULL.
        m_kakao = GoldMatch(
            shard="kakao",
            match_id="m-s1",
            revision=_rev("c"),
            source_type="unknown",
            map="Erangel_Main",
            mode="squad-fpp",
            roster_valid=True,
            start_at="2026-12-01T02:00:00Z",
            source_bytes=800,
            participants=(Participant("k1", "pk_shared", "1", "human", 50.0),),
            contributions=(
                MATCHES_CONTRIB,
                Contribution("1", "team_damage", "1", 2, Decimal("20")),
                Contribution("1", "weapon_hits", "WeapAK47_C", 2, Decimal("20"), "[0,10)"),
            ),
        )
        # Invalid roster match (training): hits/kills/damage/rates MUST be NULL.
        m_invalid = GoldMatch(
            shard="steam",
            match_id="m-inval",
            revision=_rev("d"),
            source_type="steam",
            map="Range_Main",
            mode="training",
            roster_valid=False,
            start_at="2026-12-01T03:00:00Z",
            source_bytes=300,
            contributions=(
                MATCHES_CONTRIB,
                Contribution("1", "combat_hits", "missing", 3, Decimal("30")),
            ),
        )
        # Valid match with 0 hits and 120s observed: damage_per_hit=NULL, hits_per_minute=0.
        m_zero = GoldMatch(
            shard="steam",
            match_id="m-zero",
            revision=_rev("e"),
            source_type="steam",
            map="Desert_Main",
            mode="solo-fpp",
            roster_valid=True,
            start_at="2026-12-01T04:00:00Z",
            source_bytes=400,
            contributions=(
                MATCHES_CONTRIB,
                Contribution("1", "combat_density", "observed", 0, Decimal("120")),
            ),
        )
        # Verified tournament match (team 2 has 0 kills & 0 damage) vs unverified tournament (excluded).
        m_tourn = GoldMatch(
            shard="tournament",
            match_id="m-t1",
            revision=_rev("f"),
            source_type="tournament",
            tournament_id="cup-010",
            map="Desert_Main",
            mode="squad-fpp",
            roster_valid=True,
            start_at="2026-12-01T05:00:00Z",
            source_bytes=900,
            teams=(Team("1", 1), Team("2", 2)),
            contributions=(
                MATCHES_CONTRIB,
                Contribution("1", "team_damage", "1", 2, Decimal("35")),
                Contribution("1", "team_kills", "1", 1, None),
            ),
        )
        m_tourn_unverified = GoldMatch(
            shard="tournament",
            match_id="m-t2",
            revision=_rev("0"),
            source_type="tournament",
            tournament_id=None,
            map="Desert_Main",
            mode="squad-fpp",
            roster_valid=True,
            start_at="2026-12-01T06:00:00Z",
            source_bytes=200,
            teams=(Team("1", 1),),
            contributions=(MATCHES_CONTRIB,),
        )

        snap = GoldSnapshot(
            "S-analytics",
            "spark_batch_v1",
            (m_s1, m_s2, m_kakao, m_invalid, m_zero, m_tourn, m_tourn_unverified),
            failed=(FailedMatch("steam", "m-bad", "telemetry", "invalid_schema"),),
        )
        publish_snapshot(self.conn, snap, expected_generation=0)

        # Full SQL vs independent Python oracle check.
        diffs = self._assert_views_match_oracle(snap)

        # Explicit F011 check: distinct (shard, player_key) for pk_shared across steam & kakao.
        parts = fetch(self.conn, "overview_participants")
        shared_accounts = {
            (r["shard"], r["player_key"])
            for r in parts
            if r["player_key"] == "pk_shared"
        }
        missing_keys = [r for r in parts if r["player_key"] is None]
        self.assertEqual(shared_accounts, {("steam", "pk_shared"), ("kakao", "pk_shared")})
        self.assertEqual(len(missing_keys), 1)

        # Unavailable metric appears in historical with NULL values and is excluded from unified.
        tp_hist = fetch(self.conn, "historical", metric="third_party")
        self.assertEqual(len(tp_hist), 1)
        self.assertEqual((tp_hist[0]["status"], tp_hist[0]["n"], tp_hist[0]["value"]), ("unavailable", None, None))
        self.assertEqual(fetch(self.conn, "unified", metric="third_party"), [])

        # Zero-denominator checks explicitly verified as NULL.
        zero_q = fetch(self.conn, "overview_quality", feature="damage")[0]
        self.assertIsNone(zero_q["accepted_rate"])
        kakao_w = fetch(self.conn, "history_weapons", shard="kakao", phase="*")[0]
        self.assertEqual(kakao_w["hit_share"], Decimal(1))
        self.assertIsNone(kakao_w["kill_share"])
        zero_c = fetch(self.conn, "history_combat", map="Desert_Main", mode="solo-fpp", phase="*")[0]
        self.assertIsNone(zero_c["damage_per_hit"])
        self.assertEqual(zero_c["hits_per_minute"], Decimal(0))

        # Crash a second publish midway and re-verify oracle parity after rollback.
        bad_next = GoldSnapshot("S-next-crash", "spark_batch_v1", (_gold_match("m-x", 99),))
        with self.assertRaises(_InjectedCrash):
            publish_snapshot(
                self.conn,
                bad_next,
                expected_generation=1,
                after_write=lambda step: (_ for _ in ()).throw(_InjectedCrash(step)),
            )
        diffs += self._assert_views_match_oracle(snap)
        self.__class__._evidence["ac4_oracle_view_diffs"] = diffs

    def test_ac4_session_baseline_f012_boundaries_and_details(self):
        # Historical cutoff snapshot S1:
        # Eligible (N=2):
        #   - m_past_5: dmg 5 at 30s (<= 50s cutoff), late dmg 40 at 80s (> 50s -> excluded!)
        #   - m_past_zero: 0 hits/kills/damage (genuine zero -> MUST be included in N and avg!)
        # Excluded:
        #   - m_future_50: ended after target start (F012 future leak check)
        #   - m_exact_offset: ended at exact start_at in +07:00 timezone (equal, not strictly before)
        #   - m-live (self): same (shard, match_id) ended before start ("loại chính M")
        #   - m_other_map, m_other_mode, m_short_phase, m_no_timeline, m_invalid_roster
        self._publish(
            "S1-cutoff",
            _past_match("m-past-5", 1, 5, late_damage=40),
            _past_match("m-past-zero", 1, 0),
            _past_match("m-future-50", 3, 50),
            _past_match(
                "m-exact-offset",
                1,
                80,
                start_at="2026-12-01T23:58:30Z",
                end_at="2026-12-02T07:00:00+07:00",
            ),
            _past_match("m-live", 1, 100),
            _past_match("m-other-map", 1, 70, map_name="Desert_Main"),
            _past_match("m-other-mode", 1, 70, mode="solo-fpp"),
            _past_match("m-short-phase", 1, 70, phase_end=49),
            _past_match("m-no-timeline", 1, 70, include_timeline=False),
            _past_match("m-invalid-roster", 1, 0, roster_valid=False),
        )

        # SIM_1: min_matches=2 (sufficient N=2 -> baseline_damage=(5+0)/2 = 2.5)
        # SIM_2: min_matches=3 (insufficient N=2 -> baseline & deltas MUST be NULL)
        write_sessions(
            self.conn, [_make_session("m-live", damage=7, simulation_id=SIM_1)], baseline_min_matches=2
        )
        write_sessions(
            self.conn, [_make_session("m-live", damage=7, simulation_id=SIM_2)], baseline_min_matches=3
        )

        # Publish S2 after pinning with a huge past match: pinned sessions MUST stay on S1-cutoff
        # and keep their originally pinned baseline_min_matches.
        self._publish("S2-post-cutoff", _past_match("m-post-cutoff", 1, 999))
        write_sessions(
            self.conn,
            [_make_session("m-live", damage=7, simulation_id=SIM_1, last_s=50)],
            baseline_min_matches=1,
        )

        rows = {r["simulation_id"]: r for r in fetch(self.conn, "session_view")}
        r_ok = rows[SIM_1]
        self.assertEqual(r_ok["baseline_snapshot_id"], "S1-cutoff")
        self.assertEqual(r_ok["baseline_min_matches"], 2)
        self.assertEqual(r_ok["baseline_n"], 2)
        self.assertEqual(r_ok["baseline_window_n"], 2)
        self.assertIsNone(r_ok["baseline_reason"])
        self._assert_close_or_equal(r_ok["damage"], Decimal("7"))
        self._assert_close_or_equal(r_ok["baseline_damage"], Decimal("2.5"))
        self._assert_close_or_equal(r_ok["damage_delta"], Decimal("4.5"))
        self._assert_close_or_equal(r_ok["baseline_hits"], Decimal("0.5"))
        self._assert_close_or_equal(r_ok["hits_delta"], Decimal("0.5"))
        self._assert_close_or_equal(r_ok["baseline_kills"], Decimal("0"))
        self._assert_close_or_equal(r_ok["kills_delta"], Decimal("0"))
        self._assert_close_or_equal(r_ok["window_hits_per_minute"], Decimal("1.2"))
        self._assert_close_or_equal(r_ok["baseline_window_hits_per_minute"], Decimal("0.6"))
        self._assert_close_or_equal(r_ok["window_hits_per_minute_delta"], Decimal("0.6"))

        r_few = rows[SIM_2]
        self.assertEqual(r_few["baseline_n"], 2)
        self.assertEqual(r_few["baseline_min_matches"], 3)
        self.assertEqual(r_few["baseline_reason"], "insufficient_sample")
        self._assert_close_or_equal(r_few["damage"], Decimal("7"))
        self._assert_close_or_equal(r_few["window_hits_per_minute"], Decimal("1.2"))
        for col in (
            "baseline_hits",
            "baseline_kills",
            "baseline_damage",
            "baseline_window_hits_per_minute",
            "hits_delta",
            "kills_delta",
            "damage_delta",
            "window_hits_per_minute_delta",
        ):
            self.assertIsNone(r_few[col], msg=f"{col} must be NULL on insufficient_sample")

        # Sub-microsecond boundary & different-shard same match_id (distinct M, NOT self).
        self._publish(
            "S3-precision",
            _past_match(
                "m-submicro",
                1,
                9,
                start_at="2026-12-01T23:58:00Z",
                end_at="2026-12-01T23:59:59.9999999999Z",
            ),
            _past_match("m-live", 1, 11, shard="kakao"),
        )
        # SIM_3 at exact 60s boundary (window_s == 0 -> rate columns NULL, cumulative baseline valid).
        write_sessions(
            self.conn,
            [_make_session("m-live", damage=7, simulation_id=SIM_3, last_s=60)],
            baseline_min_matches=2,
        )
        r_win0 = fetch(self.conn, "session_view", simulation_id=SIM_3)[0]
        self.assertEqual(r_win0["baseline_n"], 2)
        self.assertIsNone(r_win0["baseline_reason"])
        self._assert_close_or_equal(r_win0["baseline_damage"], Decimal("10"))
        self._assert_close_or_equal(r_win0["damage_delta"], Decimal("-3"))
        self.assertIsNone(r_win0["window_hits_per_minute"])
        self.assertIsNone(r_win0["baseline_window_hits_per_minute"])
        self.assertIsNone(r_win0["window_hits_per_minute_delta"])

        # All baseline exclusion reasons return NULL baseline & delta columns.
        reason_cases = {
            "roster_invalid": {"roster_valid": False, "damage": 0},
            "start_unverified": {"start_at": None},
            "cohort_unknown": {"map_name": "unknown"},
            "phase_unknown": {"phase": "unknown"},
            "definition_mismatch": {"definition": "other_rule_v99"},
        }
        for idx, (want_reason, kwargs) in enumerate(reason_cases.items(), 10):
            sid = f"00000000-0000-4000-8000-00000000c0{idx:02d}"
            write_sessions(
                self.conn,
                [_make_session("m-reason", simulation_id=sid, **kwargs)],
                baseline_min_matches=1,
            )
            r = fetch(self.conn, "session_view", simulation_id=sid)[0]
            self.assertEqual(r["baseline_reason"], want_reason)
            self.assertIsNone(r["baseline_damage"])
            self.assertIsNone(r["damage_delta"])

        # Session leaderboard tie-rank, kill feed ordering, and uncredited kill handling.
        extra_events = (
            StreamEvent(4, "LogPlayerKillV2", _utc("2026-12-02", 35), "d4", "1", "kill", "1", "2"),
            StreamEvent(5, "LogPlayerKillV2", _utc("2026-12-02", 40), "d5", "1", "kill", "2", "3"),
            # Uncredited kill (bluezone/self): team=None -> appears in feed, not in team kills.
            StreamEvent(6, "LogPlayerKillV2", _utc("2026-12-02", 42), "d6", "1", "kill", None, "3"),
            StreamEvent(
                7,
                "LogPlayerTakeDamage",
                _utc("2026-12-02", 45),
                "d7",
                "1",
                "hit",
                "2",
                "3",
                Decimal(7),
            ),
        )
        extra_contribs = (
            WindowContribution(0, "1", "events", "extra", 4),
            WindowContribution(0, "1", "kills", "1", 1),
            WindowContribution(0, "1", "kills", "2", 1),
            WindowContribution(0, "1", "hits", "2", 1, Decimal(7)),
        )
        write_sessions(
            self.conn,
            [
                _make_session(
                    "m-board",
                    damage=7,
                    simulation_id=SIM_4,
                    teams=("1", "2", "3"),
                    extra_events=extra_events,
                    extra_contribs=extra_contribs,
                )
            ],
            baseline_min_matches=1,
        )
        # Teams 1 and 2 tied (1 kill, 7 damage -> both place 1); Team 3 is place 3.
        teams = fetch(self.conn, "session_teams", simulation_id=SIM_4)
        self.assertEqual(
            [(r["place"], r["team_id"], r["kills"], r["damage"]) for r in teams],
            [(1, "1", 1, Decimal(7)), (1, "2", 1, Decimal(7)), (3, "3", 0, Decimal(0))],
        )
        feed = fetch(self.conn, "session_feed", simulation_id=SIM_4)
        self.assertEqual(
            [(r["event_index"], r["killer_team"], r["victim_team"]) for r in feed],
            [(4, "1", "2"), (5, "2", "3"), (6, None, "3")],
        )
        self.assertEqual(feed, sorted(feed, key=lambda r: r["position"]))

        self.__class__._evidence["ac4_f012_baseline_n"] = r_ok["baseline_n"]
        self.__class__._evidence["ac4_f012_baseline_damage"] = str(r_ok["baseline_damage"].normalize())
        self.__class__._evidence["ac4_insufficient_n_null"] = True

    def test_ac4_no_cutoff_and_repeated_phase_baseline_null(self):
        # R02 regression (analytics.md:51, streaming.md:50):
        # Session written before any snapshot pins NULL cutoff and baseline_min_matches.
        s_v1 = _make_session("m-nocut", damage=7, simulation_id=SIM_1, version=1)
        write_sessions(self.conn, [s_v1], baseline_min_matches=1)
        row = fetch(self.conn, "session_view", simulation_id=SIM_1)[0]
        self.assertEqual(row["baseline_reason"], "no_cutoff")
        self.assertIsNone(row["baseline_snapshot_id"])
        self.assertEqual(row["baseline_n"], 0)
        self.assertIsNone(row["baseline_damage"])
        self.assertIsNone(row["damage_delta"])

        # Publish S1 with a valid historical match AFTER SIM_1 was created.
        self._publish("S1", _past_match("m-past", 1, 5))

        # Retrying SIM_1 (same version or newer version) MUST keep no_cutoff and NULL baseline.
        write_sessions(self.conn, [s_v1], baseline_min_matches=1)
        s_v2 = _make_session("m-nocut", damage=12, simulation_id=SIM_1, version=2)
        write_sessions(self.conn, [s_v2], baseline_min_matches=1)
        row_after = fetch(self.conn, "session_view", simulation_id=SIM_1)[0]
        self.assertEqual(row_after["version"], 2)
        self._assert_close_or_equal(row_after["damage"], Decimal("12"))
        self.assertEqual(row_after["baseline_reason"], "no_cutoff")
        self.assertIsNone(row_after["baseline_snapshot_id"])
        self.assertEqual(row_after["baseline_n"], 0)
        for col in (
            "baseline_hits",
            "baseline_kills",
            "baseline_damage",
            "baseline_window_hits_per_minute",
            "hits_delta",
            "kills_delta",
            "damage_delta",
            "window_hits_per_minute_delta",
        ):
            self.assertIsNone(row_after[col], msg=f"{col} must stay NULL after S1 publish")

        # Contrast: a brand-new session created AFTER S1 DOES pin S1 and computes baseline=5.
        write_sessions(
            self.conn,
            [_make_session("m-nocut", damage=7, simulation_id=SIM_3)],
            baseline_min_matches=1,
        )
        r_new = fetch(self.conn, "session_view", simulation_id=SIM_3)[0]
        self.assertEqual(r_new["baseline_snapshot_id"], "S1")
        self.assertEqual(r_new["baseline_n"], 1)
        self.assertIsNone(r_new["baseline_reason"])
        self._assert_close_or_equal(r_new["baseline_damage"], Decimal("5"))
        self._assert_close_or_equal(r_new["damage_delta"], Decimal("2"))
        self.__class__._evidence["r02_no_cutoff_pinned"] = True

        # Repeated phase (1 -> 2 -> 1) in session -> phase_s is None -> baseline_reason = "phase_unknown".
        events = (
            StreamEvent(0, "LogMatchStart", _utc("2026-12-02", 0), "d0"),
            StreamEvent(1, "LogPhaseChange", _utc("2026-12-02", 10), "d1", "1"),
            StreamEvent(2, "LogPhaseChange", _utc("2026-12-02", 20), "d2", "2"),
            StreamEvent(3, "LogPhaseChange", _utc("2026-12-02", 30), "d3", "1"),
            StreamEvent(4, "LogPlayerPosition", _utc("2026-12-02", 40), "d4", "1"),
        )
        contribs = (WindowContribution(0, "unknown", "events", "all", 5),)
        write_sessions(
            self.conn,
            [
                StreamSession(
                    shard="steam",
                    match_id="m-repeat-phase",
                    revision=_rev("a"),
                    status="complete",
                    events=events,
                    contributions=contribs,
                    simulation_id=SIM_2,
                    source_type="steam",
                    map="Erangel_Main",
                    mode="squad-fpp",
                    roster_valid=True,
                    start_at=_utc("2026-12-02", 0),
                    teams=("1", "2"),
                )
            ],
            baseline_min_matches=1,
        )
        rep = fetch(self.conn, "session_view", simulation_id=SIM_2)[0]
        self.assertEqual(rep["baseline_reason"], "phase_unknown")
        self.assertIsNone(rep["baseline_damage"])

    def test_ac4_r03_stale_version_retry_rejected_both_paths(self):
        # R03 regression (streaming.md:30-32):
        # Same session & revision: write v1, write v2 with late event, then retry v1.
        # Stale v1 MUST be rejected and MUST NOT revert ledger or contributions on Path B or Path A.
        def _build_versioned(simulation_id, version, include_late):
            events = [
                StreamEvent(0, "LogMatchStart", _utc("2026-12-02", 0), "d0"),
                StreamEvent(1, "LogPhaseChange", _utc("2026-12-02", 10), "d1", "1"),
                StreamEvent(
                    2,
                    "LogPlayerTakeDamage",
                    _utc("2026-12-02", 20),
                    "d2",
                    "1",
                    "hit",
                    "1",
                    "2",
                    Decimal(10),
                ),
                StreamEvent(3, "LogPlayerPosition", _utc("2026-12-02", 40), "d3", "1"),
            ]
            if include_late:
                events.append(
                    StreamEvent(
                        4,
                        "LogPlayerTakeDamage",
                        _utc("2026-12-02", 25),
                        "d4",
                        "1",
                        "hit",
                        "1",
                        "2",
                        Decimal(7),
                    )
                )
                contribs = (
                    WindowContribution(0, "unknown", "events", "LogMatchStart", 1),
                    WindowContribution(0, "1", "events", "other", 4),
                    WindowContribution(0, "1", "hits", "1", 2, Decimal(17)),
                )
            else:
                contribs = (
                    WindowContribution(0, "unknown", "events", "LogMatchStart", 1),
                    WindowContribution(0, "1", "events", "other", 3),
                    WindowContribution(0, "1", "hits", "1", 1, Decimal(10)),
                )
            return StreamSession(
                shard="steam",
                match_id="m-r03",
                revision=_rev("a"),
                status="complete",
                events=tuple(events),
                contributions=contribs,
                simulation_id=simulation_id,
                source_type="steam",
                map="Erangel_Main",
                mode="squad-fpp",
                roster_valid=True,
                version=version,
                start_at=_utc("2026-12-02", 0),
                teams=("1", "2"),
            )

        blocked = 0

        # Path B (simulation)
        b_v1 = _build_versioned(SIM_1, version=1, include_late=False)
        b_v2 = _build_versioned(SIM_1, version=2, include_late=True)
        write_sessions(self.conn, [b_v1], baseline_min_matches=1)
        r_b1 = fetch(self.conn, "session_view", simulation_id=SIM_1)[0]
        self.assertEqual(
            (r_b1["version"], r_b1["event_count"], r_b1["hits"], r_b1["damage"]),
            (1, 4, 1, Decimal(10)),
        )

        write_sessions(self.conn, [b_v2], baseline_min_matches=1)
        r_b2 = fetch(self.conn, "session_view", simulation_id=SIM_1)[0]
        self.assertEqual(
            (r_b2["version"], r_b2["event_count"], r_b2["hits"], r_b2["damage"]),
            (2, 5, 2, Decimal(17)),
        )

        with self.assertRaises(StaleWriter):
            write_sessions(self.conn, [b_v1], baseline_min_matches=1)
        blocked += 1

        # Verify Path B view, ledger, and contributions remain intact at v2.
        r_b_after = fetch(self.conn, "session_view", simulation_id=SIM_1)[0]
        self.assertEqual(
            (r_b_after["version"], r_b_after["event_count"], r_b_after["hits"], r_b_after["damage"]),
            (2, 5, 2, Decimal(17)),
        )
        self.assertEqual(
            self.conn.execute(
                "SELECT count(*) FROM simulation.event_ledger WHERE simulation_id = %s",
                (SIM_1,),
            ).fetchone()[0],
            5,
        )
        self.assertEqual(
            self.conn.execute(
                "SELECT n, value FROM simulation.contributions "
                "WHERE simulation_id = %s AND metric = 'hits'",
                (SIM_1,),
            ).fetchone(),
            (2, Decimal(17)),
        )
        # Re-writing current version v2 stays idempotent.
        self.assertEqual(write_sessions(self.conn, [b_v2], baseline_min_matches=1), 1)

        # Path A (incremental / recent)
        a_v1 = _build_versioned("", version=1, include_late=False)
        a_v2 = _build_versioned("", version=2, include_late=True)
        publish_recent(self.conn, [a_v1])
        st_a1 = canonical_state(self.conn)
        self.assertEqual((st_a1["match_count"], st_a1["hits"], st_a1["damage"]), (1, 1, Decimal(10)))

        publish_recent(self.conn, [a_v2])
        st_a2 = canonical_state(self.conn)
        self.assertEqual((st_a2["match_count"], st_a2["hits"], st_a2["damage"]), (1, 2, Decimal(17)))

        with self.assertRaises(StaleWriter):
            publish_recent(self.conn, [a_v1])
        with self.assertRaises(StaleWriter):
            publish_recent(self.conn, [dataclasses.replace(a_v1, status="open", reason="late_retry")])
        blocked += 1

        # Verify Path A recent totals, run_status, and event_ledger remain intact at v2.
        self.assertEqual(canonical_state(self.conn), st_a2)
        self.assertEqual(
            self.conn.execute(
                "SELECT status, version, event_count FROM serving.run_status "
                "WHERE shard = 'steam' AND match_id = 'm-r03' AND revision = %s",
                (_rev("a"),),
            ).fetchone(),
            ("complete", 2, 5),
        )
        self.assertEqual(
            self.conn.execute(
                "SELECT count(*) FROM serving.event_ledger "
                "WHERE shard = 'steam' AND match_id = 'm-r03' AND revision = %s",
                (_rev("a"),),
            ).fetchone()[0],
            5,
        )
        self.assertEqual(publish_recent(self.conn, [a_v2]), 1)
        self.assertEqual(canonical_state(self.conn), st_a2)

        self.__class__._evidence["r03_stale_versions_blocked"] = blocked

    def test_ac4_r04_cumulative_vs_window_baseline_denominators(self):
        # R04 regression (analytics.md:5,51):
        # Current session at 50s with phase 1 starting at 40s (phase_s=10, window_s=50).
        # Historical match has phase 1 [10, 20] (observed phase duration 10 >= phase_s 10)
        # with damage=5 at 15s, but total match elapsed at that phase second is 20s < window_s 50s.
        # Cumulative baseline MUST return N=1, damage=5; only window rate baseline is NULL.
        m_early = _past_match(
            "m-hist-early",
            1,
            5,
            phase_begin=10,
            phase_end=20,
            hit_s=15,
            end_at="2026-12-01T00:00:20Z",
        )
        self._publish("S1-r04", m_early)

        live_session = _make_session(
            "m-live-r04",
            damage=7,
            simulation_id=SIM_1,
            phase_begin_s=40,
            hit_s=45,
            last_s=50,
        )
        write_sessions(self.conn, [live_session], baseline_min_matches=1)

        r1 = fetch(self.conn, "session_view", simulation_id=SIM_1)[0]
        self.assertEqual(r1["baseline_n"], 1)
        self.assertEqual(r1["baseline_window_n"], 0)
        self.assertIsNone(r1["baseline_reason"])
        self._assert_close_or_equal(r1["phase_s"], Decimal("10"))
        self._assert_close_or_equal(r1["window_s"], Decimal("50"))
        self._assert_close_or_equal(r1["baseline_damage"], Decimal("5"))
        self._assert_close_or_equal(r1["damage_delta"], Decimal("2"))
        self._assert_close_or_equal(r1["baseline_hits"], Decimal("1"))
        self._assert_close_or_equal(r1["hits_delta"], Decimal("0"))
        self._assert_close_or_equal(r1["baseline_kills"], Decimal("0"))
        self._assert_close_or_equal(r1["kills_delta"], Decimal("0"))
        self._assert_close_or_equal(r1["window_hits_per_minute"], Decimal("1.2"))
        self.assertIsNone(r1["baseline_window_hits_per_minute"])
        self.assertIsNone(r1["window_hits_per_minute_delta"])

        # Mixed cohort counterexample: add a second match with phase 1 [40, 60] (damage=15 at 45s)
        # that qualifies for BOTH cumulative (N=2) and 50s window rate (window_n=1).
        m_late = _past_match(
            "m-hist-late",
            1,
            15,
            phase_begin=40,
            phase_end=60,
            hit_s=45,
            end_at="2026-12-01T00:01:00Z",
        )
        self._publish("S2-r04-mixed", m_early, m_late)

        # min_matches=2: cumulative N=2 is sufficient (avg 10), window_n=1 < 2 -> rate still NULL.
        write_sessions(
            self.conn,
            [dataclasses.replace(live_session, simulation_id=SIM_2)],
            baseline_min_matches=2,
        )
        r2 = fetch(self.conn, "session_view", simulation_id=SIM_2)[0]
        self.assertEqual((r2["baseline_n"], r2["baseline_window_n"]), (2, 1))
        self.assertIsNone(r2["baseline_reason"])
        self._assert_close_or_equal(r2["baseline_damage"], Decimal("10"))
        self._assert_close_or_equal(r2["damage_delta"], Decimal("-3"))
        self.assertIsNone(r2["baseline_window_hits_per_minute"])
        self.assertIsNone(r2["window_hits_per_minute_delta"])

        # min_matches=1: cumulative averages both (10), window rate uses only m-hist-late (1.2/min).
        write_sessions(
            self.conn,
            [dataclasses.replace(live_session, simulation_id=SIM_3)],
            baseline_min_matches=1,
        )
        r3 = fetch(self.conn, "session_view", simulation_id=SIM_3)[0]
        self.assertEqual((r3["baseline_n"], r3["baseline_window_n"]), (2, 1))
        self.assertIsNone(r3["baseline_reason"])
        self._assert_close_or_equal(r3["baseline_damage"], Decimal("10"))
        self._assert_close_or_equal(r3["damage_delta"], Decimal("-3"))
        self._assert_close_or_equal(r3["baseline_window_hits_per_minute"], Decimal("1.2"))
        self._assert_close_or_equal(r3["window_hits_per_minute_delta"], Decimal("0"))

        self.__class__._evidence["r04_cumulative_n_vs_window_n"] = [
            r1["baseline_n"],
            r1["baseline_window_n"],
        ]

    def test_ac4_r05_null_event_at_batch_and_baseline(self):
        # R05 regression (data-model.md:42, analytics.md:5, streaming.md:24):
        # A Silver batch with event_at=NULL (or unparseable timestamp) on LogPhaseChange,
        # combat hit, or credited kill MUST publish cleanly, keep valid metrics & quality,
        # and MUST NOT infer missing phases or pollute baseline averages.
        data_root = self.root / "r05_bronze"
        ref_root = self.root / "r05_ref"
        batch_dir = self.root / "r05_batch"

        p1 = _actor(1, "account.r05_t1_p1", 0)
        p2 = _actor(2, "account.r05_t2_p1", 3000)
        rosters = _default_rosters("r05")

        def _base_tel(damage, *, with_kill=False):
            evs = [
                {"_T": "LogMatchStart", "_D": _utc("2026-12-01", 0)},
                {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 1},
            ]
            if damage is not None:
                evs.append(
                    {
                        "_T": "LogPlayerTakeDamage",
                        "_D": _utc("2026-12-01", 20),
                        "attacker": p1,
                        "victim": p2,
                        "damage": damage,
                        "damageTypeCategory": "Damage_Gun",
                        "damageCauserName": "WeapAK47_C",
                    }
                )
            if with_kill:
                evs.append(
                    {
                        "_T": "LogPlayerKillV2",
                        "_D": _utc("2026-12-01", 40),
                        "killer": p1,
                        "victim": p2,
                    }
                )
            evs.append({"_T": "LogMatchEnd", "_D": _utc("2026-12-01", 90)})
            return evs

        specs = (
            ("m-r05-clean", _base_tel(20)),
            ("m-r05-null-phase", _base_tel(10, with_kill=True)),
            ("m-r05-bad-ts-phase", _base_tel(5)),
            ("m-r05-null-hit", _base_tel(15)),
            ("m-r05-null-kill", _base_tel(None, with_kill=True)),
        )
        digests = {}
        for mid, tel in specs:
            digests[mid] = _write_bronze_pair(
                data_root,
                "steam",
                mid,
                _make_match_doc(mid, shard="steam", rosters=rosters),
                tel,
            )

        ref = normalize_snapshot(data_root, ref_root)
        silver_events = list(read_table(ref.path, "events"))

        # Exact R05 reproducer: LogPhaseChange with event_at=NULL (phase="2").
        base_null_phase = next(
            row
            for row in silver_events
            if row["match_id"] == "m-r05-null-phase" and row["event_type"] == "LogPhaseChange"
        )
        silver_events.append(
            dict(
                base_null_phase,
                event_index=99,
                raw_time=None,
                event_at=None,
                phase="2",
                valid_for_combat=False,
            )
        )

        # Independent counterexample: malformed non-null timestamp on LogPhaseChange (phase="3").
        base_bad_phase = next(
            row
            for row in silver_events
            if row["match_id"] == "m-r05-bad-ts-phase" and row["event_type"] == "LogPhaseChange"
        )
        silver_events.append(
            dict(
                base_bad_phase,
                event_index=99,
                raw_time="not-a-timestamp",
                event_at="not-a-timestamp",
                phase="3",
                valid_for_combat=False,
            )
        )

        # Independent counterexamples: valid hit and credited kill with event_at=NULL.
        for row in silver_events:
            if row["match_id"] == "m-r05-null-hit" and row["valid_for_combat"]:
                row["raw_time"] = None
                row["event_at"] = None
            elif row["match_id"] == "m-r05-null-kill" and row["event_type"] == "LogPlayerKillV2":
                row["raw_time"] = None
                row["event_at"] = None

        def _contrib(mid, phase, metric, dim, n, val=None):
            return {
                "shard": "steam",
                "match_id": mid,
                "phase": phase,
                "metric": metric,
                "dimension": dim,
                "subdimension": "*",
                "n": n,
                "value": val,
                "status": "available",
                "reason": None,
            }

        gold_contribs = [
            _contrib("m-r05-clean", "*", "matches", "*", 1),
            _contrib("m-r05-clean", "1", "team_damage", "1", 1, Decimal("20.000000000")),
            _contrib("m-r05-null-phase", "*", "matches", "*", 1),
            _contrib("m-r05-null-phase", "1", "team_damage", "1", 1, Decimal("10.000000000")),
            _contrib("m-r05-null-phase", "1", "team_kills", "1", 1),
            _contrib("m-r05-bad-ts-phase", "*", "matches", "*", 1),
            _contrib("m-r05-bad-ts-phase", "1", "team_damage", "1", 1, Decimal("5.000000000")),
            _contrib("m-r05-null-hit", "*", "matches", "*", 1),
            _contrib("m-r05-null-hit", "1", "team_damage", "1", 1, Decimal("15.000000000")),
            _contrib("m-r05-null-kill", "*", "matches", "*", 1),
            _contrib("m-r05-null-kill", "1", "team_kills", "1", 1),
        ]

        files = {}
        tables_to_write = {
            "gold/contributions/part-0.parquet": gold_contribs,
            "silver/events/part-0.parquet": silver_events,
            **{
                f"silver/{tbl}/part-0.parquet": list(read_table(ref.path, tbl))
                for tbl in ("matches", "participants", "teams", "quality", "kill_events")
            },
        }
        for rel, rows in tables_to_write.items():
            out_path = batch_dir / rel
            out_path.parent.mkdir(parents=True, exist_ok=True)
            pyarrow.parquet.write_table(pyarrow.Table.from_pylist(rows), out_path)
            files[rel] = {"sha256": hashlib.sha256(out_path.read_bytes()).hexdigest()}

        manifest_doc = {
            "batch_version": "spark_batch_v1",
            "batch_id": "qa-r05-batch",
            "snapshot_id": ref.snapshot_id,
            "config": {
                "hit_rule": "valid_for_combat_v1",
                "kill_rule": "linked_opposing_teams_v1",
            },
            "files": files,
            "matches": [
                {
                    "shard": "steam",
                    "match_id": mid,
                    "status": "normalized",
                    "stage": None,
                    "reason": None,
                    "match_sha256": digests[mid]["match_sha256"],
                    "telemetry_sha256": digests[mid]["telemetry_sha256"],
                }
                for mid, _ in specs
            ],
        }
        (batch_dir / "manifest.json").write_text(json.dumps(manifest_doc), encoding="utf-8")

        loaded = load_batch(batch_dir)
        self.assertEqual((len(loaded.matches), len(loaded.failed)), (5, 0))
        by_id = {m.match_id: m for m in loaded.matches}
        self.assertEqual(
            by_id["m-r05-clean"].timeline.phases,
            (PhaseSpan("1", Decimal(10), Decimal(90)),),
        )
        self.assertEqual(by_id["m-r05-null-phase"].timeline.phases, ())
        self.assertEqual(by_id["m-r05-bad-ts-phase"].timeline.phases, ())
        self.assertIsNone(by_id["m-r05-null-hit"].timeline)
        self.assertIsNone(by_id["m-r05-null-kill"].timeline)

        res = publish_snapshot(self.conn, loaded, expected_generation=0)
        self.assertEqual((res.generation, res.reused), (1, False))

        # Valid metrics and quality rows preserved across all 5 matches.
        st = canonical_state(self.conn)
        self.assertEqual(
            (st["match_count"], st["hits"], st["kills"], st["damage"]),
            (5, 4, 2, Decimal(50)),
        )
        self._assert_views_match_oracle(loaded)
        for mid, _ in specs:
            q_rows = fetch(self.conn, "overview_quality", match_id=mid)
            self.assertTrue(len(q_rows) > 0, msg=f"quality rows missing for {mid}")

        # Only m-r05-clean has a stored phase span; missing phases are never inferred.
        stored_phases = self.conn.execute(
            "SELECT match_id, phase, begin_s, end_s FROM serving.phases ORDER BY match_id, phase"
        ).fetchall()
        self.assertEqual(stored_phases, [("m-r05-clean", "1", Decimal(10), Decimal(90))])

        # Live session baseline queries:
        # - phase="2" (from NULL event_at) -> baseline_n=0, NULL baseline & deltas.
        # - phase="3" (from malformed event_at) -> baseline_n=0, NULL baseline & deltas.
        # - phase="1" -> ONLY m-r05-clean enters baseline (N=1, damage=20).
        write_sessions(
            self.conn,
            [
                _make_session(
                    "m-live-r05",
                    damage=7,
                    simulation_id=SIM_1,
                    phase="2",
                    phase_begin_s=10,
                    hit_s=20,
                    last_s=40,
                ),
                _make_session(
                    "m-live-r05",
                    damage=7,
                    simulation_id=SIM_2,
                    phase="3",
                    phase_begin_s=10,
                    hit_s=20,
                    last_s=40,
                ),
                _make_session(
                    "m-live-r05",
                    damage=7,
                    simulation_id=SIM_3,
                    phase="1",
                    phase_begin_s=10,
                    hit_s=20,
                    last_s=40,
                ),
            ],
            baseline_min_matches=1,
        )
        rows = {r["simulation_id"]: r for r in fetch(self.conn, "session_view")}

        for sid in (SIM_1, SIM_2):
            r_miss = rows[sid]
            self.assertEqual((r_miss["baseline_n"], r_miss["baseline_window_n"]), (0, 0))
            self.assertEqual(r_miss["baseline_reason"], "insufficient_sample")
            for col in (
                "baseline_hits",
                "baseline_kills",
                "baseline_damage",
                "baseline_window_hits_per_minute",
                "hits_delta",
                "kills_delta",
                "damage_delta",
                "window_hits_per_minute_delta",
            ):
                self.assertIsNone(r_miss[col], msg=f"{sid}.{col} must be NULL")

        r_clean = rows[SIM_3]
        self.assertEqual((r_clean["baseline_n"], r_clean["baseline_window_n"]), (1, 1))
        self.assertIsNone(r_clean["baseline_reason"])
        self._assert_close_or_equal(r_clean["baseline_damage"], Decimal("20"))
        self._assert_close_or_equal(r_clean["damage_delta"], Decimal("-13"))
        self._assert_close_or_equal(r_clean["baseline_hits"], Decimal("1"))
        self._assert_close_or_equal(r_clean["baseline_kills"], Decimal("0"))

        self.__class__._evidence["r05_null_ts_batch_published"] = True
        self.__class__._evidence["r05_missing_phase_baseline_n"] = rows[SIM_1]["baseline_n"]
        self.__class__._evidence["r05_clean_only_baseline_n"] = r_clean["baseline_n"]

    def test_ac4_r06_phase_transition_boundary_and_same_timestamp_order(self):
        # R06 regression (analytics.md:51, data-model.md:79):
        # Independent end-to-end verification (Bronze -> normalize_snapshot -> load_batch ->
        # publish_snapshot -> session_view) of phase transition boundaries vs match-end boundaries
        # and same-timestamp event_index ordering.
        p1 = _actor(1, "account.r06_t1_p1", 0)
        p2 = _actor(2, "account.r06_t2_p1", 3000)
        rosters = _default_rosters("r06")

        def _hit(sec, dmg):
            return {
                "_T": "LogPlayerTakeDamage",
                "_D": _utc("2026-12-01", sec),
                "attacker": p1,
                "victim": p2,
                "damage": dmg,
                "damageTypeCategory": "Damage_Gun",
                "damageCauserName": "WeapAK47_C",
            }

        def _contrib(mid, phase, metric, dim, n, val=None):
            return {
                "shard": "steam",
                "match_id": mid,
                "phase": phase,
                "metric": metric,
                "dimension": dim,
                "subdimension": "*",
                "n": n,
                "value": val,
                "status": "available",
                "reason": None,
            }

        def _build_batch(tag, snap_id, match_specs, gold_contribs):
            data_root = self.root / f"{tag}_bronze"
            ref_root = self.root / f"{tag}_ref"
            batch_dir = self.root / f"{tag}_batch"
            digests = {}
            for mid, map_name, duration, tel in match_specs:
                digests[mid] = _write_bronze_pair(
                    data_root,
                    "steam",
                    mid,
                    _make_match_doc(
                        mid,
                        shard="steam",
                        map_name=map_name,
                        duration=duration,
                        rosters=rosters,
                    ),
                    tel,
                )
            ref = normalize_snapshot(data_root, ref_root)
            files = {}
            tables_to_write = {"gold/contributions/part-0.parquet": gold_contribs}
            for tbl in ("matches", "participants", "teams", "quality", "events", "kill_events"):
                tbl_rows = list(read_table(ref.path, tbl))
                if tbl_rows:
                    tables_to_write[f"silver/{tbl}/part-0.parquet"] = tbl_rows
            for rel, tbl_rows in tables_to_write.items():
                out_path = batch_dir / rel
                out_path.parent.mkdir(parents=True, exist_ok=True)
                pyarrow.parquet.write_table(pyarrow.Table.from_pylist(tbl_rows), out_path)
                files[rel] = {"sha256": hashlib.sha256(out_path.read_bytes()).hexdigest()}
            manifest_doc = {
                "batch_version": "spark_batch_v1",
                "batch_id": f"qa-{tag}",
                "snapshot_id": snap_id,
                "config": {
                    "hit_rule": "valid_for_combat_v1",
                    "kill_rule": "linked_opposing_teams_v1",
                },
                "files": files,
                "matches": [
                    {
                        "shard": "steam",
                        "match_id": mid,
                        "status": "normalized",
                        "stage": None,
                        "reason": None,
                        "match_sha256": digests[mid]["match_sha256"],
                        "telemetry_sha256": digests[mid]["telemetry_sha256"],
                    }
                    for mid, _, _, _ in match_specs
                ],
            }
            (batch_dir / "manifest.json").write_text(json.dumps(manifest_doc), encoding="utf-8")
            return load_batch(batch_dir)

        # --------------------------------------------------------------
        # Case A: Exact R06 minimal reproducer
        # Phase 1 starts at 10s, transitions to Phase 2 at 50s (idx 2),
        # hit of 10 damage at 50s AFTER Phase 2 marker (idx 3).
        # Session B still in Phase 1 at 50s (N=1) -> Phase 2 hit MUST NOT count.
        # --------------------------------------------------------------
        tel_after = [
            {"_T": "LogMatchStart", "_D": _utc("2026-12-01", 0)},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 1},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 50), "phase": 2},
            _hit(50, 10),
            {"_T": "LogMatchEnd", "_D": _utc("2026-12-01", 90)},
        ]
        snap_s1 = _build_batch(
            "r06_s1",
            "S1-r06-repro",
            (("m-r06-after", "Erangel_Main", 90, tel_after),),
            [
                _contrib("m-r06-after", "*", "matches", "*", 1),
                _contrib("m-r06-after", "2", "team_damage", "1", 1, Decimal("10.000000000")),
            ],
        )
        m_after = snap_s1.matches[0]
        self.assertEqual(
            m_after.timeline.phases,
            (
                PhaseSpan("1", Decimal(10), Decimal(50)),
                PhaseSpan("2", Decimal(50), Decimal(90)),
            ),
        )
        self.assertEqual(
            [(f.event_index, f.kind, f.elapsed_s, f.phase, f.damage) for f in m_after.timeline.facts],
            [(3, "hit", Decimal(50), "2", Decimal("10.000000000"))],
        )
        res_s1 = publish_snapshot(self.conn, snap_s1, expected_generation=0)
        self.assertEqual(res_s1.generation, 1)

        write_sessions(
            self.conn,
            [
                _make_session(
                    "m-live-r06",
                    damage=7,
                    simulation_id=SIM_1,
                    phase="1",
                    phase_begin_s=10,
                    hit_s=30,
                    last_s=50,
                )
            ],
            baseline_min_matches=1,
        )
        r_repro = fetch(self.conn, "session_view", simulation_id=SIM_1)[0]
        self.assertEqual(r_repro["baseline_snapshot_id"], "S1-r06-repro")
        self.assertEqual((r_repro["baseline_n"], r_repro["baseline_window_n"]), (1, 1))
        self.assertIsNone(r_repro["baseline_reason"])
        self._assert_close_or_equal(r_repro["phase_s"], Decimal("40"))
        self._assert_close_or_equal(r_repro["baseline_hits"], Decimal("0"))
        self._assert_close_or_equal(r_repro["baseline_kills"], Decimal("0"))
        self._assert_close_or_equal(r_repro["baseline_damage"], Decimal("0"))
        self._assert_close_or_equal(r_repro["baseline_window_hits_per_minute"], Decimal("0"))
        self._assert_close_or_equal(r_repro["hits_delta"], Decimal("1"))
        self._assert_close_or_equal(r_repro["kills_delta"], Decimal("0"))
        self._assert_close_or_equal(r_repro["damage_delta"], Decimal("7"))
        self._assert_close_or_equal(r_repro["window_hits_per_minute"], Decimal("1.2"))
        self._assert_close_or_equal(r_repro["window_hits_per_minute_delta"], Decimal("1.2"))

        # --------------------------------------------------------------
        # Case B: Same-timestamp hits BEFORE & AFTER marker + earlier-phase accumulation
        # + after-marker kill exclusion + non-zero tumbling window rate check
        # --------------------------------------------------------------
        tel_mixed = [
            {"_T": "LogMatchStart", "_D": _utc("2026-12-01", 0)},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 2), "phase": 1},
            _hit(5, 3),  # idx 2: earlier phase 1 -> MUST be kept in cumulative
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 2},
            _hit(20, 4),  # idx 4: mid phase 2
            _hit(50, 6),  # idx 5: same ts 50s, BEFORE phase 3 marker -> MUST be kept
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 50), "phase": 3},  # idx 6
            _hit(50, 10),  # idx 7: same ts 50s, AFTER phase 3 marker -> MUST be excluded
            {"_T": "LogPlayerKillV2", "_D": _utc("2026-12-01", 50), "killer": p1, "victim": p2},  # idx 8
            {"_T": "LogMatchEnd", "_D": _utc("2026-12-01", 90)},
        ]
        snap_s2 = _build_batch(
            "r06_s2",
            "S2-r06-mixed",
            (("m-r06-mixed", "Erangel_Main", 90, tel_mixed),),
            [
                _contrib("m-r06-mixed", "*", "matches", "*", 1),
                _contrib("m-r06-mixed", "1", "team_damage", "1", 1, Decimal("3.000000000")),
                _contrib("m-r06-mixed", "2", "team_damage", "1", 2, Decimal("10.000000000")),
                _contrib("m-r06-mixed", "3", "team_damage", "1", 1, Decimal("10.000000000")),
                _contrib("m-r06-mixed", "3", "team_kills", "1", 1),
            ],
        )
        m_mixed = snap_s2.matches[0]
        self.assertEqual(
            m_mixed.timeline.phases,
            (
                PhaseSpan("1", Decimal(2), Decimal(10)),
                PhaseSpan("2", Decimal(10), Decimal(50)),
                PhaseSpan("3", Decimal(50), Decimal(90)),
            ),
        )
        self.assertEqual(
            [(f.event_index, f.kind, f.elapsed_s, f.phase, f.damage) for f in m_mixed.timeline.facts],
            [
                (2, "hit", Decimal(5), "1", Decimal("3.000000000")),
                (4, "hit", Decimal(20), "2", Decimal("4.000000000")),
                (5, "hit", Decimal(50), "2", Decimal("6.000000000")),
                (7, "hit", Decimal(50), "3", Decimal("10.000000000")),
                (8, "kill", Decimal(50), "3", None),
            ],
        )
        res_s2 = publish_snapshot(self.conn, snap_s2, expected_generation=1)
        self.assertEqual(res_s2.generation, 2)

        # SIM_2: Phase 2 at 50s (phase_s=40, window_s=50). Expected baseline: 3 hits, 0 kills, 13 dmg, 3.6/min.
        # SIM_3: Phase 2 at 70s (phase_begin=30, phase_s=40, window_s=10 -> historical window [40,50]).
        # Only idx 5 (50s before marker) falls in [40, 50] -> 1 hit / 10s = 6.0/min (NOT 12.0/min).
        sim_win_session = StreamSession(
            shard="steam",
            match_id="m-live-r06-win",
            revision=_rev("a"),
            status="complete",
            events=(
                StreamEvent(0, "LogMatchStart", _utc("2026-12-02", 0), "d0"),
                StreamEvent(1, "LogPhaseChange", _utc("2026-12-02", 30), "d1", "2"),
                StreamEvent(
                    2,
                    "LogPlayerTakeDamage",
                    _utc("2026-12-02", 35),
                    "d2",
                    "2",
                    "hit",
                    "1",
                    "2",
                    Decimal(8),
                ),
                StreamEvent(
                    3,
                    "LogPlayerTakeDamage",
                    _utc("2026-12-02", 65),
                    "d3",
                    "2",
                    "hit",
                    "1",
                    "2",
                    Decimal(7),
                ),
                StreamEvent(4, "LogPlayerPosition", _utc("2026-12-02", 70), "d4", "2"),
            ),
            contributions=(
                WindowContribution(0, "unknown", "events", "LogMatchStart", 1),
                WindowContribution(0, "2", "events", "other", 2),
                WindowContribution(0, "2", "hits", "1", 1, Decimal(8)),
                WindowContribution(1, "2", "events", "other", 2),
                WindowContribution(1, "2", "hits", "1", 1, Decimal(7)),
            ),
            simulation_id=SIM_3,
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            roster_valid=True,
            start_at=_utc("2026-12-02", 0),
            teams=("1", "2"),
        )
        write_sessions(
            self.conn,
            [
                _make_session(
                    "m-live-r06",
                    damage=7,
                    simulation_id=SIM_2,
                    phase="2",
                    phase_begin_s=10,
                    hit_s=30,
                    last_s=50,
                ),
                sim_win_session,
            ],
            baseline_min_matches=1,
        )
        r_mixed = fetch(self.conn, "session_view", simulation_id=SIM_2)[0]
        self.assertEqual((r_mixed["baseline_n"], r_mixed["baseline_window_n"]), (1, 1))
        self.assertIsNone(r_mixed["baseline_reason"])
        self._assert_close_or_equal(r_mixed["baseline_hits"], Decimal("3"))
        self._assert_close_or_equal(r_mixed["baseline_kills"], Decimal("0"))
        self._assert_close_or_equal(r_mixed["baseline_damage"], Decimal("13"))
        self._assert_close_or_equal(r_mixed["baseline_window_hits_per_minute"], Decimal("3.6"))
        self._assert_close_or_equal(r_mixed["hits_delta"], Decimal("-2"))
        self._assert_close_or_equal(r_mixed["kills_delta"], Decimal("0"))
        self._assert_close_or_equal(r_mixed["damage_delta"], Decimal("-6"))
        self._assert_close_or_equal(r_mixed["window_hits_per_minute_delta"], Decimal("-2.4"))

        r_win = fetch(self.conn, "session_view", simulation_id=SIM_3)[0]
        self.assertEqual((r_win["baseline_n"], r_win["baseline_window_n"]), (1, 1))
        self.assertIsNone(r_win["baseline_reason"])
        self._assert_close_or_equal(r_win["phase_s"], Decimal("40"))
        self._assert_close_or_equal(r_win["window_s"], Decimal("10"))
        self._assert_close_or_equal(r_win["baseline_hits"], Decimal("3"))
        self._assert_close_or_equal(r_win["baseline_kills"], Decimal("0"))
        self._assert_close_or_equal(r_win["baseline_damage"], Decimal("13"))
        self._assert_close_or_equal(r_win["hits_delta"], Decimal("-1"))
        self._assert_close_or_equal(r_win["damage_delta"], Decimal("2"))
        self._assert_close_or_equal(r_win["window_hits_per_minute"], Decimal("6"))
        self._assert_close_or_equal(r_win["baseline_window_hits_per_minute"], Decimal("6"))
        self._assert_close_or_equal(r_win["window_hits_per_minute_delta"], Decimal("0"))

        # --------------------------------------------------------------
        # Case C: Boundary distinction (match-end R04 vs zero-length transition
        # vs zero-length final phase at match end)
        # --------------------------------------------------------------
        tel_match_end = [
            {"_T": "LogMatchStart", "_D": _utc("2026-12-01", 0)},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 2), "phase": 1},
            _hit(5, 3),  # earlier phase 1
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 2},
            _hit(20, 6),  # phase 2 hit right at match end 20s (no phase 3 marker)
            {"_T": "LogMatchEnd", "_D": _utc("2026-12-01", 20)},
        ]
        tel_zero_len = [
            {"_T": "LogMatchStart", "_D": _utc("2026-12-01", 0)},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 1},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 2},
            _hit(10, 10),  # phase 2 hit at same ts 10s
            {"_T": "LogMatchEnd", "_D": _utc("2026-12-01", 90)},
        ]
        tel_last_zero = [
            {"_T": "LogMatchStart", "_D": _utc("2026-12-01", 0)},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 1},
            _hit(20, 4),  # phase 1 hit at 20s BEFORE phase 2 marker
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 20), "phase": 2},
            _hit(20, 5),  # phase 2 hit at 20s (last phase, no next marker)
            {"_T": "LogMatchEnd", "_D": _utc("2026-12-01", 20)},
        ]
        snap_s3 = _build_batch(
            "r06_s3",
            "S3-r06-bounds",
            (
                ("m-r06-match-end", "Erangel_Main", 20, tel_match_end),
                ("m-r06-zero-len", "Vikendi_Main", 90, tel_zero_len),
                ("m-r06-last-zero", "Sanhok_Main", 20, tel_last_zero),
            ),
            [
                _contrib("m-r06-match-end", "*", "matches", "*", 1),
                _contrib("m-r06-match-end", "1", "team_damage", "1", 1, Decimal("3.000000000")),
                _contrib("m-r06-match-end", "2", "team_damage", "1", 1, Decimal("6.000000000")),
                _contrib("m-r06-zero-len", "*", "matches", "*", 1),
                _contrib("m-r06-zero-len", "2", "team_damage", "1", 1, Decimal("10.000000000")),
                _contrib("m-r06-last-zero", "*", "matches", "*", 1),
                _contrib("m-r06-last-zero", "1", "team_damage", "1", 1, Decimal("4.000000000")),
                _contrib("m-r06-last-zero", "2", "team_damage", "1", 1, Decimal("5.000000000")),
            ],
        )
        by_id_s3 = {m.match_id: m for m in snap_s3.matches}
        self.assertEqual(
            by_id_s3["m-r06-match-end"].timeline.phases,
            (
                PhaseSpan("1", Decimal(2), Decimal(10)),
                PhaseSpan("2", Decimal(10), Decimal(20)),
            ),
        )
        # Zero-length phase ended by a next marker at the same instant MUST get no span.
        self.assertEqual(
            by_id_s3["m-r06-zero-len"].timeline.phases,
            (PhaseSpan("2", Decimal(10), Decimal(90)),),
        )
        # Final phase starting at match end has no next marker and keeps its span.
        self.assertEqual(
            by_id_s3["m-r06-last-zero"].timeline.phases,
            (
                PhaseSpan("1", Decimal(10), Decimal(20)),
                PhaseSpan("2", Decimal(20), Decimal(20)),
            ),
        )
        res_s3 = publish_snapshot(self.conn, snap_s3, expected_generation=2)
        self.assertEqual(res_s3.generation, 3)

        sim_zero_len = "00000000-0000-4000-8000-00000000b005"
        sim_last_p1 = "00000000-0000-4000-8000-00000000b006"
        sim_last_p2 = "00000000-0000-4000-8000-00000000b007"
        write_sessions(
            self.conn,
            [
                # Match-end R04 check: phase 2, phase_s=10, window_s=50 (20s < 50s -> window_n=0)
                _make_session(
                    "m-live-r06-end",
                    damage=7,
                    simulation_id=SIM_4,
                    map_name="Erangel_Main",
                    phase="2",
                    phase_begin_s=40,
                    hit_s=45,
                    last_s=50,
                ),
                # Zero-length phase 1 transition at 10s -> MUST NOT leak phase 2 hit
                _make_session(
                    "m-live-r06-zlen",
                    damage=7,
                    simulation_id=sim_zero_len,
                    map_name="Vikendi_Main",
                    phase="1",
                    phase_begin_s=10,
                    hit_s=10,
                    last_s=10,
                ),
                # Last-phase at match end 20s: Phase 1 session sees only 4 dmg (excludes phase 2 hit 5)
                _make_session(
                    "m-live-r06-lp1",
                    damage=7,
                    simulation_id=sim_last_p1,
                    map_name="Sanhok_Main",
                    phase="1",
                    phase_begin_s=10,
                    hit_s=15,
                    last_s=20,
                ),
                # Last-phase at match end 20s: Phase 2 session (phase_s=0) sees cumulative 4 + 5 = 9 dmg
                _make_session(
                    "m-live-r06-lp2",
                    damage=7,
                    simulation_id=sim_last_p2,
                    map_name="Sanhok_Main",
                    phase="2",
                    phase_begin_s=20,
                    hit_s=20,
                    last_s=20,
                ),
            ],
            baseline_min_matches=1,
        )
        rows_s3 = {r["simulation_id"]: r for r in fetch(self.conn, "session_view")}

        r_end = rows_s3[SIM_4]
        self.assertEqual((r_end["baseline_n"], r_end["baseline_window_n"]), (1, 0))
        self.assertIsNone(r_end["baseline_reason"])
        self._assert_close_or_equal(r_end["baseline_hits"], Decimal("2"))
        self._assert_close_or_equal(r_end["baseline_damage"], Decimal("9"))
        self._assert_close_or_equal(r_end["hits_delta"], Decimal("-1"))
        self._assert_close_or_equal(r_end["damage_delta"], Decimal("-2"))
        self.assertIsNone(r_end["baseline_window_hits_per_minute"])
        self.assertIsNone(r_end["window_hits_per_minute_delta"])

        r_zero = rows_s3[sim_zero_len]
        self.assertEqual((r_zero["baseline_n"], r_zero["baseline_window_n"]), (0, 0))
        self.assertEqual(r_zero["baseline_reason"], "insufficient_sample")
        for col in (
            "baseline_hits",
            "baseline_kills",
            "baseline_damage",
            "baseline_window_hits_per_minute",
            "hits_delta",
            "kills_delta",
            "damage_delta",
            "window_hits_per_minute_delta",
        ):
            self.assertIsNone(r_zero[col], msg=f"zero-len {col} must be NULL")

        r_lp1 = rows_s3[sim_last_p1]
        self.assertEqual((r_lp1["baseline_n"], r_lp1["baseline_window_n"]), (1, 1))
        self.assertIsNone(r_lp1["baseline_reason"])
        self._assert_close_or_equal(r_lp1["baseline_hits"], Decimal("1"))
        self._assert_close_or_equal(r_lp1["baseline_damage"], Decimal("4"))
        self._assert_close_or_equal(r_lp1["damage_delta"], Decimal("3"))
        self._assert_close_or_equal(r_lp1["baseline_window_hits_per_minute"], Decimal("3"))
        self._assert_close_or_equal(r_lp1["window_hits_per_minute_delta"], Decimal("0"))

        r_lp2 = rows_s3[sim_last_p2]
        self.assertEqual((r_lp2["baseline_n"], r_lp2["baseline_window_n"]), (1, 1))
        self.assertIsNone(r_lp2["baseline_reason"])
        self._assert_close_or_equal(r_lp2["baseline_hits"], Decimal("2"))
        self._assert_close_or_equal(r_lp2["baseline_damage"], Decimal("9"))
        self._assert_close_or_equal(r_lp2["damage_delta"], Decimal("-2"))
        self._assert_close_or_equal(r_lp2["baseline_window_hits_per_minute"], Decimal("6"))
        self._assert_close_or_equal(r_lp2["window_hits_per_minute_delta"], Decimal("-3"))

        self.__class__._evidence["r06_repro_after_marker_excluded"] = True
        self.__class__._evidence["r06_same_ts_before_after_damage"] = format(
            r_mixed["baseline_damage"].normalize(), "f"
        )
        self.__class__._evidence["r06_window_rate_and_delta"] = [
            format(r_win["baseline_window_hits_per_minute"].normalize(), "f"),
            format(r_win["window_hits_per_minute_delta"].normalize(), "f"),
        ]
        self.__class__._evidence["r06_match_end_vs_zero_len_n"] = [
            r_end["baseline_n"],
            r_end["baseline_window_n"],
            r_zero["baseline_n"],
        ]

    # ------------------------------------------------------------------
    # Integration & Safety: load_batch (Silver/Gold Parquet), tamper, compose
    # ------------------------------------------------------------------

    def test_load_batch_two_shards_reconciliation_and_tamper_rejection(self):
        data_root = self.root / "batch_bronze"
        ref_root = self.root / "batch_ref"
        batch_dir = self.root / "batch_out"

        p1 = _actor(1, "account.b_t1_p1", 0)
        p2 = _actor(2, "account.b_t2_p1", 3000)
        rosters = _default_rosters("b")

        tel_steam = [
            {"_T": "LogMatchStart", "_D": _utc("2026-12-01", 0)},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 1},
            {
                "_T": "LogPlayerTakeDamage",
                "_D": _utc("2026-12-01", 20),
                "attacker": p1,
                "victim": p2,
                "damage": 10,
                "damageTypeCategory": "Damage_Gun",
                "damageCauserName": "WeapAK47_C",
            },
            {"_T": "LogPlayerKillV2", "_D": _utc("2026-12-01", 40), "killer": p1, "victim": p2},
            {"_T": "LogMatchEnd", "_D": _utc("2026-12-01", 90)},
        ]
        tel_kakao = [
            {"_T": "LogMatchStart", "_D": _utc("2026-12-01", 0)},
            {"_T": "LogPhaseChange", "_D": _utc("2026-12-01", 10), "phase": 1},
            {
                "_T": "LogPlayerTakeDamage",
                "_D": _utc("2026-12-01", 30),
                "attacker": p1,
                "victim": p2,
                "damage": 20,
                "damageTypeCategory": "Damage_Gun",
                "damageCauserName": "WeapM24_C",
            },
            {"_T": "LogMatchEnd", "_D": _utc("2026-12-01", 90)},
        ]

        d_steam = _write_bronze_pair(
            data_root, "steam", "m-batch", _make_match_doc("m-batch", shard="steam", rosters=rosters), tel_steam
        )
        d_kakao = _write_bronze_pair(
            data_root, "kakao", "m-batch", _make_match_doc("m-batch", shard="kakao", rosters=rosters), tel_kakao
        )
        d_bad = _write_bronze_pair(
            data_root,
            "steam",
            "m-bad",
            _make_match_doc("m-bad", shard="steam", rosters=rosters),
            {},
            telemetry_raw=b'{"not":"an_array"}',
        )

        ref = normalize_snapshot(data_root, ref_root)
        gold_contribs = [
            {
                "shard": "steam",
                "match_id": "m-batch",
                "phase": "*",
                "metric": "matches",
                "dimension": "*",
                "subdimension": "*",
                "n": 1,
                "value": None,
                "status": "available",
                "reason": None,
            },
            {
                "shard": "steam",
                "match_id": "m-batch",
                "phase": "1",
                "metric": "team_damage",
                "dimension": "1",
                "subdimension": "*",
                "n": 1,
                "value": Decimal("10.000000000"),
                "status": "available",
                "reason": None,
            },
            {
                "shard": "steam",
                "match_id": "m-batch",
                "phase": "1",
                "metric": "team_kills",
                "dimension": "1",
                "subdimension": "*",
                "n": 1,
                "value": None,
                "status": "available",
                "reason": None,
            },
            {
                "shard": "kakao",
                "match_id": "m-batch",
                "phase": "*",
                "metric": "matches",
                "dimension": "*",
                "subdimension": "*",
                "n": 1,
                "value": None,
                "status": "available",
                "reason": None,
            },
            {
                "shard": "kakao",
                "match_id": "m-batch",
                "phase": "1",
                "metric": "team_damage",
                "dimension": "1",
                "subdimension": "*",
                "n": 1,
                "value": Decimal("20.000000000"),
                "status": "available",
                "reason": None,
            },
        ]

        files = {}
        tables_to_write = {
            "gold/contributions/part-0.parquet": gold_contribs,
            **{
                f"silver/{tbl}/part-0.parquet": list(read_table(ref.path, tbl))
                for tbl in ("matches", "participants", "teams", "quality", "events", "kill_events")
            },
        }
        for rel, rows in tables_to_write.items():
            out_path = batch_dir / rel
            out_path.parent.mkdir(parents=True, exist_ok=True)
            pyarrow.parquet.write_table(pyarrow.Table.from_pylist(rows), out_path)
            files[rel] = {"sha256": hashlib.sha256(out_path.read_bytes()).hexdigest()}

        manifest_doc = {
            "batch_version": "spark_batch_v1",
            "batch_id": "qa-batch-1",
            "snapshot_id": ref.snapshot_id,
            "config": {
                "hit_rule": "valid_for_combat_v1",
                "kill_rule": "linked_opposing_teams_v1",
            },
            "files": files,
            "matches": [
                {
                    "shard": "steam",
                    "match_id": "m-batch",
                    "status": "normalized",
                    "stage": None,
                    "reason": None,
                    "match_sha256": d_steam["match_sha256"],
                    "telemetry_sha256": d_steam["telemetry_sha256"],
                },
                {
                    "shard": "kakao",
                    "match_id": "m-batch",
                    "status": "normalized",
                    "stage": None,
                    "reason": None,
                    "match_sha256": d_kakao["match_sha256"],
                    "telemetry_sha256": d_kakao["telemetry_sha256"],
                },
                {
                    "shard": "steam",
                    "match_id": "m-bad",
                    "status": "failed",
                    "stage": "telemetry",
                    "reason": "invalid_schema",
                    "match_sha256": d_bad["match_sha256"],
                    "telemetry_sha256": d_bad["telemetry_sha256"],
                },
            ],
        }
        (batch_dir / "manifest.json").write_text(json.dumps(manifest_doc), encoding="utf-8")

        loaded = load_batch(batch_dir)
        self.assertEqual((len(loaded.matches), len(loaded.failed), loaded.definition), (2, 1, DEFINITION))
        publish_snapshot(self.conn, loaded, expected_generation=0)

        st = canonical_state(self.conn)
        self.assertEqual((st["match_count"], st["hits"], st["kills"], st["damage"]), (2, 2, 1, Decimal(30)))
        self.assertEqual(
            [(r["shard"], r["match_id"], r["reason"]) for r in fetch(self.conn, "overview_failures")],
            [("steam", "m-bad", "invalid_schema")],
        )

        # Reject tampered checksum, extra file, missing file, and symlink.
        target = batch_dir / "gold/contributions/part-0.parquet"
        original = target.read_bytes()
        try:
            target.write_bytes(original + b"\x00")
            with self.assertRaises(InvalidInput):
                load_batch(batch_dir)

            target.write_bytes(original)
            extra = target.with_name("part-extra.parquet")
            extra.write_bytes(original)
            with self.assertRaises(InvalidInput):
                load_batch(batch_dir)
            extra.unlink()

            outside = self.root / "outside.parquet"
            outside.write_bytes(original)
            target.unlink()
            target.symlink_to(outside)
            with self.assertRaises(InvalidInput):
                load_batch(batch_dir)

            target.unlink()
            with self.assertRaises(InvalidInput):
                load_batch(batch_dir)
        finally:
            if target.is_symlink() or target.exists():
                target.unlink()
            target.write_bytes(original)

        # Rejected loads must not alter PostgreSQL state.
        self.assertEqual(canonical_state(self.conn), st)

    def test_postgres_compose_and_schema_safety(self):
        compose = (REPO_ROOT / "infra/compose/postgres.yaml").read_text(encoding="utf-8")
        self.assertIn('"127.0.0.1:5432:5432"', compose)
        self.assertIn("${WWDM_PG_PASSWORD:?", compose)
        self.assertIn("../../db/serving.sql:/docker-entrypoint-initdb.d/serving.sql:ro", compose)
        self.assertIn("pg_isready", compose)
        self.assertNotIn("0.0.0.0:5432", compose)

        # Schema install is idempotent and preserves published canonical data.
        self._publish("S-idem", _gold_match("m1", 10))
        before = canonical_state(self.conn)
        install(self.conn)
        self.assertEqual(canonical_state(self.conn), before)

        # Rejects open transaction on write / reading API.
        other = self._connect()
        with other.transaction():
            with self.assertRaises(ServingError):
                publish_snapshot(
                    other,
                    GoldSnapshot("S-tx", "spark_batch_v1", (_gold_match("m2", 5),)),
                    expected_generation=1,
                )
            with self.assertRaises(ServingError):
                with reading(other):
                    pass

        # Verify canonical role exists and is NOLOGIN alongside simulation & reader roles.
        roles = {
            name: canlogin
            for name, canlogin in self.conn.execute(
                "SELECT rolname, rolcanlogin FROM pg_roles WHERE rolname = ANY(%s)",
                ([CANONICAL_ROLE, SIMULATION_ROLE, "wwdm_reader"],),
            ).fetchall()
        }
        self.assertEqual(
            roles, {CANONICAL_ROLE: False, SIMULATION_ROLE: False, "wwdm_reader": False}
        )


if __name__ == "__main__":
    unittest.main()
