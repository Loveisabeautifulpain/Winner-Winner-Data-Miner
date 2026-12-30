"""Independent acceptance test suite for WWDM TASK-011 (Overview & History Dashboard).

Expected outcomes derived before inspecting implementation from tasks/TASK-011.md,
docs/product/analytics.md, docs/architecture/data-model.md, docs/testing/fixtures.md
(F007, F011), and docs/testing/test-strategy.md.
Uses disposable PostgreSQL at WWDM_PG_DSN, temp directories, and offline synthetic data only.
"""

import builtins
import hashlib
import http.client
import json
import os
import tempfile
import unittest
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from xml.sax.saxutils import escape as xml_escape

from psycopg import conninfo, errors, sql
from psycopg.rows import dict_row
from streamlit.testing.v1 import AppTest

from apps.dashboard import (
    HISTORY_CHARTS,
    OVERVIEW_CHARTS,
    Filters,
    figure,
    history,
    options,
    overview,
    read_snapshot,
)
from pipelines.normalize.contract import ROLE_OF_FEATURE
from services.serving import (
    DEFINITION,
    CollectorRun,
    Conflict,
    Contribution,
    FailedMatch,
    GoldMatch,
    GoldSnapshot,
    InvalidInput,
    Participant,
    Quality,
    RunResult,
    connect,
    current,
    fetch,
    install,
    load_run,
    publish_runs,
    publish_snapshot,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
SURVIVAL_EDGES_S = (0, 60, 300, 600, 900, 1200, 1500, 1800)
SHARE_CHART_KEYS = frozenset(
    {
        "matches_by_map_mode",
        "events_by_type",
        "participant_kinds",
        "feature_matches",
        "feature_values",
        "weapon_hits",
        "weapon_kills",
        "hit_kinds",
    }
)
LOCATION_CHART_KEYS = frozenset({"kill_location", "death_location"})
RULE_CHART_KEYS = frozenset({"first_hit_distance", "third_party"})
EXPECTED_FIXTURE_SVG_SPECS = (
    ("overview", "run_complete"),
    ("overview", "matches_by_map_mode"),
    ("overview", "events_by_type"),
    ("overview", "participant_kinds"),
    ("overview", "feature_matches"),
    ("overview", "feature_values"),
    ("history", "weapon_hits"),
    ("history", "weapon_kills"),
    ("history", "damage_histogram"),
    ("history", "damage_by_distance"),
    ("history", "combat_density"),
    ("history", "hit_kinds"),
    ("history", "survival"),
    ("history", "kill_location"),
    ("history", "death_location"),
)


def _rev(ch):
    return ch * 64 + "." + ch * 64


def _survival_bin(seconds):
    if seconds is None:
        return "unknown"
    for low, high in zip(SURVIVAL_EDGES_S, SURVIVAL_EDGES_S[1:]):
        if seconds < high:
            return f"[{low},{high})"
    return f"[{SURVIVAL_EDGES_S[-1]},inf)"


def _write_run_jsonl(root, run_id, rows):
    path = Path(root) / "runs" / run_id / "results.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        json.dumps(
            {
                "shard": shard,
                "match_id": match_id,
                "outcome": outcome,
                "stage": "complete" if outcome == "complete" else outcome,
                "reason": None if outcome == "complete" else outcome,
                "attempts": 1,
                "duration_ms": 10,
                "downloaded_bytes": 100 if outcome == "complete" else 0,
            },
            separators=(",", ":"),
        )
        for shard, match_id, outcome in rows
    ]
    payload = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
    path.write_bytes(payload)
    return path


def _build_rich_fixture_matches():
    """Synthetic F011-extended fixture exercising all Overview & History metrics."""
    m1 = GoldMatch(
        shard="steam",
        match_id="m_secret_f011_01",
        revision=_rev("1"),
        source_type="steam",
        map="Erangel_Main",
        mode="squad-fpp",
        roster_valid=True,
        created_at="2026-12-01T09:59:00Z",
        start_at="2026-12-01T10:00:00Z",
        end_at="2026-12-01T10:20:00Z",
        duration_s=1200.0,
        source_bytes=1200,
        participants=(
            Participant("part_secret_1a", "pk_secret_shared", "1", "human", 450.0),
            Participant("part_secret_1b", None, "2", "unknown", 120.0),
            Participant("part_secret_1c", "pk_secret_bot1", "2", "bot", None),
        ),
        quality=(
            Quality(
                "event",
                "LogPlayerTakeDamage",
                True,
                "missing_time=1",
                5,
                4,
                1,
            ),
            Quality("event", "LogPlayerKillV2", True, None, 2, 2, 0),
            Quality("known_type", "*", True, None, 7, 6, 1),
            Quality(
                "victim_location",
                "LogPlayerTakeDamage",
                True,
                None,
                5,
                4,
                1,
            ),
        ),
        contributions=(
            Contribution("*", "matches", "*", 1),
            Contribution("1", "team_damage", "1", 1, Decimal("10")),
            Contribution("1", "team_kills", "1", 1, None),
            Contribution("1", "combat_hits", "excluded", 1, None),
            Contribution(
                "1", "weapon_hits", "WeapM24_C", 1, Decimal("10"), subdimension="[0,50)"
            ),
            Contribution("1", "weapon_kills", "WeapM24_C", 1, None),
            Contribution("1", "damage_histogram", "[0,25)", 1, Decimal("10")),
            Contribution("1", "damage_by_distance", "[0,50)", 1, Decimal("10")),
            Contribution("1", "combat_density", "observed", 1, Decimal("60")),
            Contribution("1", "hits_by_kind", "human", 1, None),
            Contribution("*", "survival", "[300,600)", 1, Decimal("450")),
            Contribution("*", "survival", "[60,300)", 1, Decimal("120")),
            Contribution("*", "survival", "unknown", 1, None),
            Contribution("1", "kill_location", "10:20", 1, None),
            Contribution("1", "death_location", "11:21", 1, None),
            Contribution(
                "*",
                "first_hit_distance",
                "*",
                None,
                None,
                status="unavailable",
                reason="rule_not_run",
            ),
            Contribution(
                "*",
                "third_party",
                "*",
                None,
                None,
                status="unavailable",
                reason="rule_not_run",
            ),
        ),
    )

    m2 = GoldMatch(
        shard="steam",
        match_id="m_secret_f011_02",
        revision=_rev("2"),
        source_type="steam",
        map="Erangel_Main",
        mode="duo-fpp",
        roster_valid=True,
        created_at="2026-12-02T09:59:00Z",
        start_at="2026-12-02T10:00:00Z",
        end_at="2026-12-02T10:15:00Z",
        duration_s=900.0,
        source_bytes=800,
        participants=(
            Participant("part_secret_2a", "pk_secret_shared", "1", "human", 700.0),
        ),
        quality=(
            # Intentionally omits victim_location to verify ROLE_OF_FEATURE denominator.
            Quality("event", "LogPlayerTakeDamage", True, None, 3, 3, 0),
        ),
        contributions=(
            Contribution("*", "matches", "*", 1),
            Contribution("2", "team_damage", "1", 2, Decimal("30")),
            Contribution(
                "2",
                "weapon_hits",
                "WeapAK47_C",
                1,
                Decimal("20"),
                subdimension="[50,100)",
            ),
            Contribution(
                "2",
                "weapon_hits",
                "unknown",
                1,
                Decimal("10"),
                subdimension="unknown",
            ),
            Contribution("2", "damage_histogram", "[0,25)", 2, Decimal("30")),
            Contribution("2", "damage_by_distance", "[50,100)", 1, Decimal("20")),
            Contribution("2", "damage_by_distance", "unknown", 1, Decimal("10")),
            Contribution("2", "combat_density", "observed", 2, Decimal("120")),
            Contribution("2", "hits_by_kind", "bot", 1, None),
            Contribution("2", "hits_by_kind", "unknown", 1, None),
            Contribution("*", "survival", "[600,900)", 1, Decimal("700")),
        ),
    )

    m3 = GoldMatch(
        shard="kakao",
        match_id="m_secret_f011_01",
        revision=_rev("3"),
        source_type="unknown",
        map="Miramar_Main",
        mode="squad-fpp",
        roster_valid=True,
        created_at="2026-12-03T09:59:00Z",
        start_at="2026-12-03T10:00:00Z",
        end_at="2026-12-03T10:20:00Z",
        duration_s=1200.0,
        source_bytes=2000,
        participants=(
            Participant("part_secret_3a", "pk_secret_shared", "1", "bot", 40.0),
        ),
        quality=(
            Quality("event", "LogPlayerTakeDamage", True, None, 4, 4, 0),
            Quality(
                "victim_location",
                "LogPlayerTakeDamage",
                False,
                "missing_coords",
                4,
                0,
                4,
            ),
        ),
        contributions=(
            Contribution("*", "matches", "*", 1),
            Contribution("1", "team_damage", "1", 2, Decimal("20")),
            Contribution(
                "1",
                "weapon_hits",
                "WeapAK47_C",
                2,
                Decimal("20"),
                subdimension="[0,50)",
            ),
            Contribution("1", "damage_histogram", "[0,25)", 2, Decimal("20")),
            Contribution("1", "damage_by_distance", "[0,50)", 2, Decimal("20")),
            Contribution("1", "combat_density", "observed", 2, Decimal("60")),
            Contribution("1", "hits_by_kind", "bot", 2, None),
            Contribution("*", "survival", "[0,60)", 1, Decimal("40")),
            Contribution("1", "kill_location", "unknown", 1, None),
            Contribution("1", "death_location", "unknown", 1, None),
        ),
    )
    failed = (
        FailedMatch("steam", "m_secret_failed_01", "normalize", "corrupt_telemetry"),
    )
    return (m1, m2, m3), failed


def _figure_to_svg(fig):
    """Deterministic, pure-Python SVG renderer of a Plotly Figure (no kaleido required)."""
    spec = fig.to_dict()
    layout = spec.get("layout", {})
    traces = spec.get("data", [])
    title = layout.get("title", {}).get("text", "")
    width = 900
    height = int(layout.get("height") or 420)

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">',
        f'<rect x="0" y="0" width="{width}" height="{height}" fill="#ffffff"/>',
        f'<text x="24" y="30" font-family="sans-serif" font-size="16" '
        f'font-weight="bold" fill="#111827">{xml_escape(str(title))}</text>',
    ]

    if traces and traces[0].get("type") == "heatmap":
        n_maps = len(traces)
        panel_h = max(120, (height - 60) // max(1, n_maps))
        for idx, trace in enumerate(traces):
            y0 = 52 + idx * panel_h
            name = str(trace.get("name", f"map_{idx}"))
            parts.append(
                f'<text x="24" y="{y0 + 16}" font-family="sans-serif" '
                f'font-size="13" fill="#374151">{xml_escape(name)}</text>'
            )
            xs = list(trace.get("x") or [])
            ys = list(trace.get("y") or [])
            z = trace.get("z") or []
            max_z = max(
                (val for row in z for val in row if val is not None), default=1
            )
            cell_w = min(48, max(16, (width - 120) // max(1, len(xs))))
            cell_h = min(48, max(16, (panel_h - 40) // max(1, len(ys))))
            for r_i, row in enumerate(z):
                for c_i, val in enumerate(row):
                    cx = 80 + c_i * cell_w
                    cy = y0 + 24 + r_i * cell_h
                    if val is None:
                        fill = "#f3f4f6"
                    else:
                        alpha = 0.25 + 0.75 * (float(val) / float(max_z or 1))
                        red_g = int(255 * (1.0 - 0.75 * alpha))
                        fill = f"rgb(220,{red_g},{red_g})"
                    parts.append(
                        f'<rect x="{cx}" y="{cy}" width="{cell_w - 2}" '
                        f'height="{cell_h - 2}" fill="{fill}" stroke="#d1d5db"/>'
                    )
                    if val is not None:
                        parts.append(
                            f'<text x="{cx + cell_w // 2}" y="{cy + cell_h // 2 + 4}" '
                            f'text-anchor="middle" font-family="sans-serif" '
                            f'font-size="11" fill="#111827">{xml_escape(str(val))}</text>'
                        )
    elif traces and traces[0].get("orientation") == "h":
        trace = traces[0]
        xs = list(trace.get("x") or [])
        ys = list(trace.get("y") or [])
        texts = list(trace.get("text") or [])
        max_x = max([float(v) for v in xs if v is not None] or [1.0])
        scale_max = max(1.0, max_x)
        bar_h = 22
        gap = 8
        plot_x = 260
        plot_w = width - plot_x - 90
        for idx, (label, val) in enumerate(zip(ys, xs)):
            cy = 56 + idx * (bar_h + gap)
            bw = 0 if val is None else max(1, int((float(val) / scale_max) * plot_w))
            parts.append(
                f'<text x="{plot_x - 10}" y="{cy + 15}" text-anchor="end" '
                f'font-family="sans-serif" font-size="12" fill="#1f2937">'
                f'{xml_escape(str(label))}</text>'
            )
            parts.append(
                f'<rect x="{plot_x}" y="{cy}" width="{bw}" height="{bar_h}" '
                f'fill="#2563eb"/>'
            )
            caption = (
                str(texts[idx])
                if idx < len(texts) and texts[idx] is not None
                else f"{val:.3f}"
            )
            parts.append(
                f'<text x="{plot_x + bw + 6}" y="{cy + 15}" font-family="sans-serif" '
                f'font-size="11" fill="#374151">{xml_escape(caption)}</text>'
            )
    else:
        palette = ("#2563eb", "#059669", "#d97706", "#7c3aed")
        categories = list(
            dict.fromkeys(
                str(x) for trace in traces for x in (trace.get("x") or [])
            )
        )
        max_y = max(
            [
                float(y)
                for trace in traces
                for y in (trace.get("y") or [])
                if y is not None
            ]
            or [1.0]
        )
        if max_y <= 0:
            max_y = 1.0
        plot_x, plot_y = 70, 60
        plot_w, plot_h = width - 110, height - 120
        parts.append(
            f'<line x1="{plot_x}" y1="{plot_y + plot_h}" '
            f'x2="{plot_x + plot_w}" y2="{plot_y + plot_h}" stroke="#9ca3af"/>'
        )
        n_cats = max(1, len(categories))
        group_w = plot_w / n_cats
        n_traces = max(1, len(traces))
        bar_w = max(8.0, (group_w * 0.72) / n_traces)
        for c_i, cat in enumerate(categories):
            gx = plot_x + c_i * group_w + group_w * 0.14
            parts.append(
                f'<text x="{plot_x + (c_i + 0.5) * group_w:.1f}" '
                f'y="{plot_y + plot_h + 20}" text-anchor="middle" '
                f'font-family="sans-serif" font-size="12" fill="#1f2937">'
                f'{xml_escape(cat)}</text>'
            )
            for t_i, trace in enumerate(traces):
                mapping = {
                    str(x): y
                    for x, y in zip(trace.get("x") or [], trace.get("y") or [])
                }
                if cat not in mapping or mapping[cat] is None:
                    continue
                val = float(mapping[cat])
                bh = (val / max_y) * plot_h
                bx = gx + t_i * bar_w
                by = plot_y + plot_h - bh
                color = palette[t_i % len(palette)]
                parts.append(
                    f'<rect x="{bx:.1f}" y="{by:.1f}" width="{bar_w - 2:.1f}" '
                    f'height="{max(1.0, bh):.1f}" fill="{color}"/>'
                )
                parts.append(
                    f'<text x="{bx + (bar_w - 2) / 2:.1f}" y="{by - 4:.1f}" '
                    f'text-anchor="middle" font-family="sans-serif" font-size="10" '
                    f'fill="#374151">{xml_escape(f"{val:g}")}</text>'
                )

    parts.append("</svg>")
    return ("\n".join(parts) + "\n").encode("utf-8")


def _independent_sql_oracle(conn, filters):
    """Direct SQL oracle querying base PostgreSQL tables independently of dashboard code."""
    with conn.cursor(row_factory=dict_row) as cur:
        active = cur.execute(
            """
            SELECT a.generation, a.load_id, s.snapshot_id, s.metric_version,
                   s.definition, s.batch_id
            FROM serving.active_snapshot a
            LEFT JOIN serving.snapshots s USING (load_id)
            """
        ).fetchone()
        if active["load_id"] is None:
            return {"active": active, "overview_matches": [], "history_matches": []}

        load_id = active["load_id"]
        clauses = ["load_id = %s"]
        params = [load_id]
        if filters.source is not None:
            clauses.append("source_type = %s")
            params.append(filters.source)
        if filters.map is not None:
            clauses.append("map = %s")
            params.append(filters.map)
        if filters.mode is not None:
            clauses.append("mode = %s")
            params.append(filters.mode)
        if filters.date_from is not None:
            clauses.append("match_date IS NOT NULL AND match_date >= %s")
            params.append(filters.date_from)
        if filters.date_to is not None:
            clauses.append("match_date IS NOT NULL AND match_date <= %s")
            params.append(filters.date_to)
        where_sql = " AND ".join(clauses)

        cov_rows = cur.execute(
            f"""
            SELECT shard, match_id, source_type, map, mode, match_date,
                   roster_valid, source_bytes
            FROM serving.coverage
            WHERE {where_sql}
            ORDER BY shard, match_id
            """,
            params,
        ).fetchall()
        ov_keys = [(r["shard"], r["match_id"]) for r in cov_rows]
        ov_set = set(ov_keys)
        ov_dates = [r["match_date"] for r in cov_rows if r["match_date"] is not None]
        ov_provenance = {
            "latest_match_date": max(ov_dates, default=None),
            "sources": dict(Counter(r["source_type"] for r in cov_rows)),
        }

        # Overview stats & charts from base tables
        ov_stats = {
            "matches": len(ov_keys),
            "source_bytes": (
                sum(r["source_bytes"] for r in cov_rows if r["source_bytes"] is not None)
                if any(r["source_bytes"] is not None for r in cov_rows)
                else None
            ),
            "source_bytes_missing": sum(r["source_bytes"] is None for r in cov_rows),
        }

        part_rows = cur.execute(
            """
            SELECT shard, match_id, participant_id, player_key, kind, survival_s
            FROM serving.participants
            WHERE load_id = %s
            """,
            (load_id,),
        ).fetchall()
        ov_parts = [r for r in part_rows if (r["shard"], r["match_id"]) in ov_set]
        distinct_players = {
            (r["shard"], r["player_key"])
            for r in ov_parts
            if r["player_key"] is not None
        }
        ov_stats["players"] = len(distinct_players) if distinct_players else None
        ov_stats["missing_players"] = sum(r["player_key"] is None for r in ov_parts)

        qual_rows = cur.execute(
            """
            SELECT shard, match_id, feature, event_type, eligible, reason,
                   input_count, accepted_count, rejected_count
            FROM serving.quality
            WHERE load_id = %s
            """,
            (load_id,),
        ).fetchall()
        ov_qual = [r for r in qual_rows if (r["shard"], r["match_id"]) in ov_set]
        ev_qual = [r for r in ov_qual if r["feature"] == "event"]
        ov_stats["event_indices"] = (
            sum(r["input_count"] for r in ev_qual) if ev_qual else None
        )
        ov_stats["event_indices_missing"] = len(ov_set) - len(
            {(r["shard"], r["match_id"]) for r in ev_qual}
        )

        # Runs from collection.runs & collection.run_results
        run_ids = [
            r["run_id"]
            for r in cur.execute(
                "SELECT run_id FROM collection.runs WHERE load_id = %s ORDER BY run_id",
                (load_id,),
            ).fetchall()
        ]
        all_covered = {
            (r["shard"], r["match_id"])
            for r in cur.execute(
                "SELECT shard, match_id FROM serving.coverage WHERE load_id = %s",
                (load_id,),
            ).fetchall()
        }
        run_rows = cur.execute(
            """
            SELECT run_id, shard, match_id, outcome
            FROM collection.run_results
            WHERE load_id = %s
            """,
            (load_id,),
        ).fetchall()
        runs_oracle = None
        if run_ids:
            runs_oracle = {}
            for rid in run_ids:
                complete_in_ov = len(
                    {
                        (r["shard"], r["match_id"])
                        for r in run_rows
                        if r["run_id"] == rid
                        and r["outcome"] == "complete"
                        and (r["shard"], r["match_id"]) in ov_set
                    }
                )
                uncovered = len(
                    {
                        (r["shard"], r["match_id"])
                        for r in run_rows
                        if r["run_id"] == rid
                        and r["outcome"] == "complete"
                        and (r["shard"], r["match_id"]) not in all_covered
                    }
                )
                runs_oracle[rid] = {"value": complete_in_ov, "uncovered": uncovered}

        # Map/mode distribution
        map_mode_counts = Counter(f"{r['map']} · {r['mode']}" for r in cov_rows)

        # Events by type
        ev_by_type = Counter()
        for r in ev_qual:
            ev_by_type[r["event_type"]] += r["input_count"]
        ev_unknown = sum(
            r["rejected_count"] for r in ov_qual if r["feature"] == "known_type"
        )

        # Participants by kind
        kind_counts = Counter(
            r["kind"] if r["kind"] in ("human", "bot", "unknown") else "unknown"
            for r in ov_parts
        )

        # Features (matches and values), expanding ROLE_OF_FEATURE against event rows
        ev_by_match = {}
        feat_map = {}
        for r in ov_qual:
            mk = (r["shard"], r["match_id"])
            feat_map.setdefault((r["feature"], r["event_type"]), {})[mk] = (
                bool(r["eligible"]),
                int(r["accepted_count"]),
                int(r["input_count"]),
                int(r["rejected_count"]),
            )
            if r["feature"] == "event":
                ev_by_match.setdefault(r["event_type"], {})[mk] = int(r["input_count"])
        feature_matches = {}
        feature_values = {}
        for (feat, etype), per_match in feat_map.items():
            if feat in ROLE_OF_FEATURE:
                for mk, cnt in ev_by_match.get(etype, {}).items():
                    per_match.setdefault(mk, (False, 0, cnt, cnt))
            lbl = f"{feat} · {etype}"
            elig = sum(1 for v in per_match.values() if v[0])
            checked = len(per_match)
            acc = sum(v[1] for v in per_match.values())
            needed = sum(v[2] for v in per_match.values())
            rej = sum(v[3] for v in per_match.values())
            feature_matches[lbl] = (elig, checked, checked - elig)
            feature_values[lbl] = (acc, needed, rej)

        # History match filtering on base tables
        contrib_rows = cur.execute(
            """
            SELECT c.shard, c.match_id, v.map, v.mode, v.roster_valid,
                   c.phase, c.metric, c.dimension, c.subdimension,
                   c.n, c.value, c.status, c.reason
            FROM serving.contributions c
            JOIN serving.coverage v USING (load_id, shard, match_id)
            WHERE c.load_id = %s
            """,
            (load_id,),
        ).fetchall()
        avail = [r for r in contrib_rows if r["status"] == "available"]
        hist_set = set(ov_set)
        if filters.phase is not None:
            phase_matches = {
                (r["shard"], r["match_id"])
                for r in avail
                if r["phase"] == filters.phase
            }
            hist_set &= phase_matches
        if filters.weapon is not None:
            weapon_matches = {
                (r["shard"], r["match_id"])
                for r in avail
                if (filters.phase is None or r["phase"] == filters.phase)
                and r["metric"] in ("weapon_hits", "weapon_kills")
                and r["dimension"] == filters.weapon
            }
            hist_set &= weapon_matches
        if filters.kind is not None:
            kind_from_hits = {
                (r["shard"], r["match_id"])
                for r in avail
                if (filters.phase is None or r["phase"] == filters.phase)
                and r["metric"] == "hits_by_kind"
                and r["dimension"] == filters.kind
            }
            kind_from_parts = {
                (r["shard"], r["match_id"])
                for r in part_rows
                if (
                    r["kind"]
                    if r["kind"] in ("human", "bot", "unknown")
                    else "unknown"
                )
                == filters.kind
            }
            hist_set &= kind_from_hits | kind_from_parts

        h_cov_rows = [r for r in cov_rows if (r["shard"], r["match_id"]) in hist_set]
        h_dates = [r["match_date"] for r in h_cov_rows if r["match_date"] is not None]
        hist_provenance = {
            "latest_match_date": max(h_dates, default=None),
            "sources": dict(Counter(r["source_type"] for r in h_cov_rows)),
        }

        h_rows = [
            r
            for r in avail
            if (r["shard"], r["match_id"]) in hist_set
            and (filters.phase is None or r["phase"] == filters.phase)
        ]
        h_parts = [r for r in part_rows if (r["shard"], r["match_id"]) in hist_set]

        def _weapon_oracle(metric):
            counts = Counter()
            for r in h_rows:
                if r["metric"] == metric:
                    counts[r["dimension"]] += int(r["n"])
            known = {k: v for k, v in counts.items() if k != "unknown"}
            total = sum(known.values())
            unknown = counts["unknown"]
            shown = (
                {filters.weapon: known.get(filters.weapon, 0)}
                if filters.weapon is not None
                else known
            )
            return {"known": shown, "total": total, "unknown": unknown}

        dmg_hist = Counter()
        for r in h_rows:
            if r["metric"] == "damage_histogram":
                dmg_hist[r["dimension"]] += int(r["n"])

        dist_hits = Counter()
        dist_dmg = defaultdict(Decimal)
        dist_has_val = defaultdict(bool)
        if filters.weapon is None:
            dist_iter = (
                (r["dimension"], r) for r in h_rows if r["metric"] == "damage_by_distance"
            )
        else:
            dist_iter = (
                (r["subdimension"], r)
                for r in h_rows
                if r["metric"] == "weapon_hits" and r["dimension"] == filters.weapon
            )
        for lbl, r in dist_iter:
            bin_lbl = "unknown" if lbl == "*" else lbl
            dist_hits[bin_lbl] += int(r["n"])
            if r["value"] is not None:
                dist_dmg[bin_lbl] += r["value"]
                dist_has_val[bin_lbl] = True
        dist_known = {
            k: (float(dist_dmg[k]) if dist_has_val[k] else None, v)
            for k, v in dist_hits.items()
            if k != "unknown"
        }

        dens_groups = {}
        dens_unknown = 0
        for r in h_rows:
            if r["metric"] == "combat_density" and r["roster_valid"]:
                if r["dimension"] != "observed":
                    dens_unknown += int(r["n"])
                else:
                    gk = (r["map"], r["mode"], r["phase"])
                    g = dens_groups.setdefault(
                        gk, {"hits": 0, "seconds": Decimal(0), "matches": set()}
                    )
                    g["hits"] += int(r["n"])
                    if r["value"]:
                        g["seconds"] += r["value"]
                        g["matches"].add((r["shard"], r["match_id"]))
        kind_by_grp = Counter()
        for r in h_rows:
            if r["metric"] == "hits_by_kind":
                kind_by_grp[(r["map"], r["mode"], r["phase"], r["dimension"])] += int(
                    r["n"]
                )

        hit_kinds = Counter()
        for r in h_rows:
            if r["metric"] == "hits_by_kind":
                hit_kinds[r["dimension"]] += int(r["n"])

        surv_counts = Counter()
        if filters.kind is None:
            for r in h_rows:
                if r["metric"] == "survival":
                    surv_counts[r["dimension"]] += int(r["n"])
        else:
            for r in h_parts:
                rk = (
                    r["kind"]
                    if r["kind"] in ("human", "bot", "unknown")
                    else "unknown"
                )
                if rk == filters.kind:
                    surv_counts[_survival_bin(r["survival_s"])] += 1

        def _loc_oracle(metric):
            cells = Counter()
            unknown = 0
            for r in h_rows:
                if r["metric"] == metric:
                    if r["dimension"] == "unknown":
                        unknown += int(r["n"])
                    else:
                        x_s, y_s = r["dimension"].split(":")
                        cells[(r["map"], int(x_s), int(y_s))] += int(r["n"])
            return {"cells": dict(cells), "unknown": unknown}

        return {
            "active": active,
            "overview_matches": ov_keys,
            "overview_provenance": ov_provenance,
            "overview_stats": ov_stats,
            "runs": runs_oracle,
            "map_modes": dict(map_mode_counts),
            "events_by_type": dict(ev_by_type),
            "events_unknown": ev_unknown,
            "participant_kinds": dict(kind_counts),
            "feature_matches": feature_matches,
            "feature_values": feature_values,
            "history_matches": sorted(hist_set),
            "history_provenance": hist_provenance,
            "weapon_hits": _weapon_oracle("weapon_hits"),
            "weapon_kills": _weapon_oracle("weapon_kills"),
            "damage_histogram": dict(dmg_hist),
            "damage_by_distance": {
                "known": dist_known,
                "unknown": dist_hits["unknown"],
            },
            "combat_density": {
                "groups": dens_groups,
                "kinds": kind_by_grp,
                "unknown": dens_unknown,
            },
            "hit_kinds": dict(hit_kinds),
            "survival": dict(surv_counts),
            "kill_location": _loc_oracle("kill_location"),
            "death_location": _loc_oracle("death_location"),
        }


class TestTask011DashboardAcceptance(unittest.TestCase):
    """Independent QA acceptance suite for TASK-011 (AC1-AC4, CR-011-02/04/05/06, QA-GAP-011-01)."""

    @classmethod
    def setUpClass(cls):
        cls._evidence = {
            "suite": "TASK-011-QA",
            "ac1_f011_total_damage": None,
            "ac1_f011_map1_n_damage": None,
            "ac1_f011_map3_empty": False,
            "ac1_f011_distinct_players_missing": None,
            "ac1_sql_verified_charts": 0,
            "ac2_special_states_verified": [],
            "ac3_snapshot_switch_versions": [],
            "ac3_bronze_blocked_and_zero_api_calls": False,
            "ac3_reader_rbac_denied_ops": 0,
            "ac4_canaries_checked": 0,
            "ac4_leaks_found": None,
            "ac4_streamlit_apptest_passed": False,
            "cr011_02_runs_overlap_and_compat": False,
            "cr011_04_m24_unknown_missing_rate": None,
            "cr011_04_missing_bytes_states": [],
            "cr011_05_overview_vs_history_m24": None,
            "cr011_05_apptest_tabs_verified": False,
            "cr011_06_attacker_team_hit_values": None,
            "cr011_06_zero_denom_rates": None,
            "cr011_06_apptest_verified": False,
            "qa_gap_011_01_svg_count": 0,
            "qa_gap_011_01_manifest_verified": False,
            "real_data": "NOT RUN",
        }

    @classmethod
    def tearDownClass(cls):
        print("EVIDENCE", json.dumps(cls._evidence, sort_keys=True), flush=True)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="wwdm-qa011-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

        admin = connect()
        self.addCleanup(admin.close)
        dbname = "wwdm_qa011_" + uuid.uuid4().hex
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
        matches,
        *,
        failed=(),
        metric_version="spark_batch_v1",
        batch_id="batch-qa011",
    ):
        gen = current(self.conn)["generation"]
        snap = GoldSnapshot(
            snapshot_id=snapshot_id,
            metric_version=metric_version,
            matches=tuple(matches),
            failed=tuple(failed),
            definition=DEFINITION,
            batch_id=batch_id,
        )
        return publish_snapshot(self.conn, snap, expected_generation=gen)

    def _assert_figure_matches_chart(self, chart):
        fig = figure(chart)
        if chart.state != "ok":
            self.assertIsNone(
                fig, f"{chart.key} state={chart.state} must not render a figure"
            )
            return None

        self.assertIsNotNone(fig, f"{chart.key} state=ok must render a figure")
        meta = fig.layout.meta
        self.assertEqual(meta["key"], chart.key)
        self.assertEqual(meta["match_count"], chart.match_count)
        self.assertEqual(meta["n"], chart.n)
        self.assertEqual(meta["unknown"], chart.unknown)
        self.assertIn(f"N={chart.match_count}", fig.layout.title.text)

        drawn_pts = [p for p in chart.points if p["value"] is not None]
        if chart.key in LOCATION_CHART_KEYS:
            by_map = defaultdict(dict)
            for p in drawn_pts:
                by_map[p["map"]][(p["x"], p["y"])] = p["value"]
            self.assertEqual(len(fig.data), len(by_map))
            for trace in fig.data:
                self.assertEqual(trace.type, "heatmap")
                xs = list(trace.x)
                ys = list(trace.y)
                expected_cells = by_map[trace.name]
                for r_i, y_val in enumerate(ys):
                    for c_i, x_val in enumerate(xs):
                        actual_z = trace.z[r_i][c_i]
                        if (x_val, y_val) in expected_cells:
                            self.assertEqual(actual_z, expected_cells[(x_val, y_val)])
                        else:
                            self.assertIsNone(
                                actual_z,
                                f"Unpopulated heatmap cell {(x_val, y_val)} must be None, not 0",
                            )
        elif chart.key in SHARE_CHART_KEYS:
            self.assertEqual(len(fig.data), 1)
            trace = fig.data[0]
            self.assertEqual(trace.orientation, "h")
            self.assertEqual(list(trace.y), [p["label"] for p in drawn_pts])
            self.assertEqual(len(trace.x), len(drawn_pts))
            for idx, pt in enumerate(drawn_pts):
                self.assertAlmostEqual(float(trace.x[idx]), float(pt["value"]), places=9)
                self.assertEqual(
                    list(trace.customdata[idx]), [pt["numerator"], pt["denominator"]]
                )
        else:
            seen = {}
            for trace in fig.data:
                grp = trace.name
                for idx, lbl in enumerate(trace.x):
                    seen[(grp, lbl)] = (
                        float(trace.y[idx]),
                        list(trace.customdata[idx]),
                    )
            self.assertEqual(len(seen), len(drawn_pts))
            for pt in drawn_pts:
                key = (pt.get("group"), pt["label"])
                self.assertIn(key, seen)
                y_val, cdata = seen[key]
                self.assertAlmostEqual(y_val, float(pt["value"]), places=9)
                if pt.get("numerator") is None:
                    self.assertIsNone(cdata[0])
                else:
                    self.assertAlmostEqual(
                        float(cdata[0]), float(pt["numerator"]), places=9
                    )
                if pt.get("denominator") is None:
                    self.assertIsNone(cdata[1])
                else:
                    self.assertAlmostEqual(
                        float(cdata[1]), float(pt["denominator"]), places=9
                    )
        return fig

    def _assert_pages_match_sql_oracle(self, ov_page, hist_page, oracle, filters):
        """Cross-verify every Overview & History stat, provenance and chart against independent SQL."""
        verified = 0
        # Per-tab provenance (CR-011-05)
        self.assertEqual(
            ov_page.provenance["latest_match_date"],
            oracle["overview_provenance"]["latest_match_date"],
        )
        self.assertEqual(
            ov_page.provenance["sources"],
            oracle["overview_provenance"]["sources"],
        )
        self.assertEqual(
            hist_page.provenance["latest_match_date"],
            oracle["history_provenance"]["latest_match_date"],
        )
        self.assertEqual(
            hist_page.provenance["sources"],
            oracle["history_provenance"]["sources"],
        )

        # Overview N and stats
        self.assertEqual(ov_page.match_count, len(oracle["overview_matches"]))
        if oracle["overview_matches"]:
            st_exp = oracle["overview_stats"]
            self.assertEqual(ov_page.stats["matches"].value, st_exp["matches"])
            self.assertEqual(ov_page.stats["source_bytes"].value, st_exp["source_bytes"])
            self.assertEqual(
                ov_page.stats["source_bytes"].missing, st_exp["source_bytes_missing"]
            )
            self.assertEqual(ov_page.stats["players"].value, st_exp["players"])
            self.assertEqual(
                ov_page.stats["players"].missing, st_exp["missing_players"]
            )
            self.assertEqual(
                ov_page.stats["event_indices"].value, st_exp["event_indices"]
            )
            self.assertEqual(
                ov_page.stats["event_indices"].missing, st_exp["event_indices_missing"]
            )

            # 1. run_complete
            c_runs = ov_page.charts["run_complete"]
            if oracle["runs"] is None:
                self.assertEqual(c_runs.state, "missing")
            else:
                self.assertEqual(c_runs.state, "ok")
                actual_runs = {
                    p["label"]: {"value": p["value"], "uncovered": p["uncovered"]}
                    for p in c_runs.points
                }
                self.assertEqual(actual_runs, oracle["runs"])
            self._assert_figure_matches_chart(c_runs)
            verified += 1

            # 2. matches_by_map_mode
            c_mm = ov_page.charts["matches_by_map_mode"]
            self.assertEqual(c_mm.state, "ok")
            total_m = len(oracle["overview_matches"])
            actual_mm = {
                p["label"]: (p["numerator"], p["denominator"], p["value"])
                for p in c_mm.points
            }
            for lbl, cnt in oracle["map_modes"].items():
                num, den, val = actual_mm[lbl]
                self.assertEqual((num, den), (cnt, total_m))
                self.assertAlmostEqual(val, cnt / total_m, places=9)
            self._assert_figure_matches_chart(c_mm)
            verified += 1

            # 3. events_by_type
            c_ev = ov_page.charts["events_by_type"]
            if oracle["events_by_type"]:
                self.assertEqual(c_ev.state, "ok")
                tot_ev = sum(oracle["events_by_type"].values())
                self.assertEqual(c_ev.unknown, oracle["events_unknown"])
                self.assertEqual(c_ev.n, tot_ev - oracle["events_unknown"])
                actual_ev = {
                    p["label"]: (p["numerator"], p["denominator"], p["value"])
                    for p in c_ev.points
                }
                for etype, cnt in oracle["events_by_type"].items():
                    num, den, val = actual_ev[etype]
                    self.assertEqual((num, den), (cnt, tot_ev))
                    self.assertAlmostEqual(val, cnt / tot_ev, places=9)
            self._assert_figure_matches_chart(c_ev)
            verified += 1

            # 4. participant_kinds
            c_pk = ov_page.charts["participant_kinds"]
            tot_p = sum(oracle["participant_kinds"].values())
            if tot_p:
                self.assertEqual(c_pk.state, "ok")
                actual_pk = {
                    p["label"]: (p["numerator"], p["denominator"], p["value"])
                    for p in c_pk.points
                }
                for k_name, cnt in oracle["participant_kinds"].items():
                    num, den, val = actual_pk[k_name]
                    self.assertEqual((num, den), (cnt, tot_p))
                    self.assertAlmostEqual(val, cnt / tot_p, places=9)
            self._assert_figure_matches_chart(c_pk)
            verified += 1

            # 5 & 6. feature_matches, feature_values (including per-feature missing & missing_rate)
            for c_key, o_key in (
                ("feature_matches", "feature_matches"),
                ("feature_values", "feature_values"),
            ):
                ch = ov_page.charts[c_key]
                actual_f = {
                    p["label"]: (
                        p["numerator"],
                        p["denominator"],
                        p["value"],
                        p["missing"],
                        p["missing_rate"],
                    )
                    for p in ch.points
                }
                for lbl, (num_e, den_e, miss_e) in oracle[o_key].items():
                    num_a, den_a, val_a, miss_a, mrate_a = actual_f[lbl]
                    self.assertEqual((num_a, den_a, miss_a), (num_e, den_e, miss_e))
                    if den_e == 0:
                        self.assertIsNone(val_a)
                        self.assertIsNone(mrate_a)
                    else:
                        self.assertAlmostEqual(val_a, num_e / den_e, places=9)
                        self.assertAlmostEqual(mrate_a, miss_e / den_e, places=9)
                self._assert_figure_matches_chart(ch)
                verified += 1
        else:
            for ch in ov_page.charts.values():
                self.assertEqual(ch.state, "empty")
                self._assert_figure_matches_chart(ch)
                verified += 1

        # History N and charts
        self.assertEqual(hist_page.match_count, len(oracle["history_matches"]))
        for key, (_, splits) in HISTORY_CHARTS.items():
            ch = hist_page.charts[key]
            blocked = [
                name
                for name in ("weapon", "phase", "kind")
                if getattr(filters, name) is not None and name not in splits
            ]
            if not oracle["history_matches"]:
                self.assertEqual(ch.state, "empty")
                self._assert_figure_matches_chart(ch)
                verified += 1
                continue
            if key in RULE_CHART_KEYS:
                self.assertEqual(ch.state, "rule_not_run")
                self._assert_figure_matches_chart(ch)
                verified += 1
                continue
            if blocked:
                self.assertEqual(ch.state, "unsupported_filter")
                self._assert_figure_matches_chart(ch)
                verified += 1
                continue

            if key in ("weapon_hits", "weapon_kills"):
                exp = oracle[key]
                self.assertEqual(ch.n, exp["total"])
                self.assertEqual(ch.unknown, exp["unknown"])
                if exp["total"] == 0:
                    self.assertEqual(ch.state, "zero_denominator")
                else:
                    self.assertEqual(ch.state, "ok")
                    actual = {
                        p["label"]: (p["numerator"], p["denominator"], p["value"])
                        for p in ch.points
                    }
                    for w_id, cnt in exp["known"].items():
                        num, den, val = actual[w_id]
                        self.assertEqual((num, den), (cnt, exp["total"]))
                        self.assertAlmostEqual(val, cnt / exp["total"], places=9)
            elif key == "damage_histogram":
                exp = oracle["damage_histogram"]
                known = {k: v for k, v in exp.items() if k != "unknown"}
                tot = sum(known.values())
                self.assertEqual(ch.n, tot)
                self.assertEqual(ch.unknown, exp.get("unknown", 0))
                if tot > 0:
                    self.assertEqual(ch.state, "ok")
                    actual = {p["label"]: p["value"] for p in ch.points}
                    self.assertEqual(actual, known)
            elif key == "damage_by_distance":
                exp = oracle["damage_by_distance"]
                tot = sum(v[1] for v in exp["known"].values())
                self.assertEqual(ch.n, tot)
                self.assertEqual(ch.unknown, exp["unknown"])
                if tot == 0:
                    self.assertEqual(
                        ch.state,
                        "missing_coordinates" if exp["unknown"] else "zero_denominator",
                    )
                else:
                    self.assertEqual(ch.state, "ok")
                    actual = {
                        p["label"]: (p["numerator"], p["denominator"], p["value"])
                        for p in ch.points
                    }
                    for lbl, (dmg_e, cnt_e) in exp["known"].items():
                        num_a, den_a, val_a = actual[lbl]
                        self.assertEqual(den_a, cnt_e)
                        self.assertAlmostEqual(num_a, dmg_e, places=9)
                        self.assertAlmostEqual(val_a, dmg_e / cnt_e, places=9)
            elif key == "combat_density":
                exp = oracle["combat_density"]
                groups = exp["groups"]
                tot_hits = sum(g["hits"] for g in groups.values())
                self.assertEqual(ch.n, tot_hits)
                self.assertEqual(ch.unknown, exp["unknown"])
                if any(g["seconds"] > 0 for g in groups.values()):
                    self.assertEqual(ch.state, "ok")
                    actual = {
                        (p["group"], p["label"]): p for p in ch.points
                    }
                    for (mp, md, ph), g in groups.items():
                        pt = actual[(f"{mp} · {md}", ph)]
                        self.assertEqual(pt["numerator"], g["hits"])
                        self.assertAlmostEqual(
                            pt["denominator"], float(g["seconds"]) / 60.0, places=9
                        )
                        self.assertAlmostEqual(
                            pt["value"],
                            float(Decimal(g["hits"] * 60) / g["seconds"]),
                            places=9,
                        )
                        self.assertEqual(pt["match_count"], len(g["matches"]))
                        bots = exp["kinds"][(mp, md, ph, "bot")]
                        humans = exp["kinds"][(mp, md, ph, "human")]
                        if bots + humans == 0:
                            self.assertIsNone(pt["bot_share"])
                        else:
                            self.assertAlmostEqual(
                                pt["bot_share"], bots / (bots + humans), places=9
                            )
            elif key == "hit_kinds":
                exp = oracle["hit_kinds"]
                known = {k: v for k, v in exp.items() if k != "unknown"}
                tot = sum(known.values())
                self.assertEqual(ch.n, tot)
                self.assertEqual(ch.unknown, exp.get("unknown", 0))
                if filters.kind == "unknown" or tot == 0:
                    self.assertEqual(ch.state, "zero_denominator")
                else:
                    self.assertEqual(ch.state, "ok")
                    expected_shown = (
                        {filters.kind: known.get(filters.kind, 0)}
                        if filters.kind is not None
                        else known
                    )
                    actual = {
                        p["label"]: (p["numerator"], p["denominator"], p["value"])
                        for p in ch.points
                    }
                    for k_name, cnt in expected_shown.items():
                        num, den, val = actual[k_name]
                        self.assertEqual((num, den), (cnt, tot))
                        self.assertAlmostEqual(val, cnt / tot, places=9)
            elif key == "survival":
                exp = oracle["survival"]
                known = {k: v for k, v in exp.items() if k != "unknown"}
                tot = sum(known.values())
                self.assertEqual(ch.n, tot)
                self.assertEqual(ch.unknown, exp.get("unknown", 0))
                if tot > 0:
                    self.assertEqual(ch.state, "ok")
                    actual = {p["label"]: p["value"] for p in ch.points}
                    self.assertEqual(actual, known)
            elif key in LOCATION_CHART_KEYS:
                exp = oracle[key]
                tot = sum(exp["cells"].values())
                self.assertEqual(ch.n, tot)
                self.assertEqual(ch.unknown, exp["unknown"])
                if tot == 0:
                    self.assertEqual(
                        ch.state,
                        "missing_coordinates" if exp["unknown"] else "zero_denominator",
                    )
                else:
                    self.assertEqual(ch.state, "ok")
                    actual = {(p["map"], p["x"], p["y"]): p["value"] for p in ch.points}
                    self.assertEqual(actual, exp["cells"])

            self._assert_figure_matches_chart(ch)
            verified += 1

        return verified

    def test_ac1_f011_exact_fixture_and_player_variant(self):
        """AC1 + F011: two-map/two-shard damage 10+20=30, null kill share, map1/map3 filters, distinct (shard, player_key)."""
        # Part A: F007 + F011 base (same match_id across 2 shards, 2 maps, damage 10 & 20, 0 kills)
        f011_m1 = GoldMatch(
            shard="steam",
            match_id="m_f011_same_id",
            revision=_rev("a"),
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            start_at="2026-12-01T00:00:00Z",
            end_at="2026-12-01T00:10:00Z",
            source_bytes=500,
            participants=(
                Participant("p1", "pk_shared", "1", "human", 300.0),
                Participant("p2", None, "2", "unknown", 100.0),
            ),
            contributions=(
                Contribution("*", "matches", "*", 1),
                Contribution("1", "team_damage", "1", 1, Decimal("10")),
                Contribution(
                    "1",
                    "weapon_hits",
                    "WeapHK416_C",
                    1,
                    Decimal("10"),
                    subdimension="[0,50)",
                ),
                Contribution("1", "damage_by_distance", "[0,50)", 1, Decimal("10")),
                Contribution("1", "damage_histogram", "[0,25)", 1, Decimal("10")),
            ),
        )
        f011_m2 = GoldMatch(
            shard="kakao",
            match_id="m_f011_same_id",
            revision=_rev("b"),
            source_type="unknown",
            map="Miramar_Main",
            mode="squad-fpp",
            start_at="2026-12-01T00:00:00Z",
            end_at="2026-12-01T00:10:00Z",
            source_bytes=700,
            participants=(Participant("p1", "pk_shared", "1", "bot", 200.0),),
            contributions=(
                Contribution("*", "matches", "*", 1),
                Contribution("1", "team_damage", "1", 1, Decimal("20")),
                Contribution(
                    "1",
                    "weapon_hits",
                    "WeapHK416_C",
                    1,
                    Decimal("20"),
                    subdimension="[0,50)",
                ),
                Contribution("1", "damage_by_distance", "[0,50)", 1, Decimal("20")),
                Contribution("1", "damage_histogram", "[0,25)", 1, Decimal("20")),
            ),
        )
        self._publish("snap-f011-base", (f011_m1, f011_m2))
        snap = read_snapshot(self.conn)

        # Unfiltered: 2 distinct matches, total damage 30, kill_share is null (zero_denominator)
        hist_all = history(snap)
        self.assertEqual(hist_all.match_count, 2)
        dist_all = hist_all.charts["damage_by_distance"]
        self.assertEqual(dist_all.state, "ok")
        self.assertEqual(len(dist_all.points), 1)
        self.assertAlmostEqual(dist_all.points[0]["numerator"], 30.0, places=9)
        self.assertEqual(dist_all.points[0]["denominator"], 2)
        self.assertAlmostEqual(dist_all.points[0]["value"], 15.0, places=9)
        self.assertEqual(hist_all.charts["weapon_kills"].state, "zero_denominator")
        self.assertIsNone(figure(hist_all.charts["weapon_kills"]))

        # Verify SQL view history_weapons also has NULL kill_share
        hw_rows = fetch(self.conn, "history_weapons", phase="*")
        self.assertTrue(all(r["kill_share"] is None for r in hw_rows))

        # Filter map 1 -> N=1, damage 10
        hist_map1 = history(snap, Filters(map="Erangel_Main"))
        self.assertEqual(hist_map1.match_count, 1)
        self.assertAlmostEqual(
            hist_map1.charts["damage_by_distance"].points[0]["numerator"],
            10.0,
            places=9,
        )

        # Filter map 3 (absent) -> empty, no fake 0
        ov_map3 = overview(snap, Filters(map="Vikendi_Main"))
        hist_map3 = history(snap, Filters(map="Vikendi_Main"))
        self.assertEqual(ov_map3.match_count, 0)
        self.assertEqual(hist_map3.match_count, 0)
        for ch in (*ov_map3.charts.values(), *hist_map3.charts.values()):
            self.assertEqual(ch.state, "empty")
            self.assertEqual(ch.points, ())
            self.assertIsNone(figure(ch))

        # Part B: F011 player variant:
        # 2 matches in same shard (steam) with same player_key,
        # 1 match in another shard (kakao) with same player_key,
        # 1 participant with player_key=None -> 2 accounts, 1 missing-key participant.
        f011_m3_same_shard = GoldMatch(
            shard="steam",
            match_id="m_f011_second_steam",
            revision=_rev("c"),
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            start_at="2026-12-02T00:00:00Z",
            end_at="2026-12-02T00:10:00Z",
            source_bytes=600,
            participants=(Participant("p1", "pk_shared", "1", "human", 400.0),),
            contributions=(Contribution("*", "matches", "*", 1),),
        )
        self._publish("snap-f011-players", (f011_m1, f011_m2, f011_m3_same_shard))
        snap_p = read_snapshot(self.conn)
        ov_all = overview(snap_p)
        self.assertEqual(ov_all.match_count, 3)
        self.assertEqual(ov_all.stats["players"].value, 2)
        self.assertEqual(ov_all.stats["players"].missing, 1)
        self.assertEqual(ov_all.stats["players"].state, "ok")

        # Independent counterexample: filter to Erangel_Main (2 steam matches sharing pk_shared)
        # Must deduplicate across matches to 1 account (not 2), while keeping 1 missing-key participant.
        ov_erangel = overview(snap_p, Filters(map="Erangel_Main"))
        self.assertEqual(ov_erangel.match_count, 2)
        self.assertEqual(ov_erangel.stats["players"].value, 1)
        self.assertEqual(ov_erangel.stats["players"].missing, 1)
        by_kind = {p["label"]: p for p in ov_erangel.charts["participant_kinds"].points}
        self.assertEqual(by_kind["human"]["players"], 1)
        self.assertEqual(by_kind["human"]["numerator"], 2)
        self.assertEqual(by_kind["unknown"]["players"], 0)
        self.assertEqual(by_kind["unknown"]["missing_key"], 1)

        # Independent SQL confirmation
        with self.conn.cursor() as cur:
            distinct_cnt, missing_cnt = cur.execute(
                """
                SELECT count(DISTINCT (p.shard, p.player_key))
                           FILTER (WHERE p.player_key IS NOT NULL),
                       count(*) FILTER (WHERE p.player_key IS NULL)
                FROM serving.active_snapshot a
                JOIN serving.participants p USING (load_id)
                """
            ).fetchone()
        self.assertEqual((distinct_cnt, missing_cnt), (2, 1))

        self._evidence["ac1_f011_total_damage"] = 30.0
        self._evidence["ac1_f011_map1_n_damage"] = [1, 10.0]
        self._evidence["ac1_f011_map3_empty"] = True
        self._evidence["ac1_f011_distinct_players_missing"] = [2, 1]

    def test_ac1_all_charts_reconcile_with_independent_sql_and_filters(self):
        """AC1: every Overview & History chart matches independent base-table SQL across filters."""
        matches, failed = _build_rich_fixture_matches()
        self._publish("snap-rich-01", matches, failed=failed)

        run_a = load_run(
            _write_run_jsonl(
                self.root,
                "run_a",
                [
                    ("steam", "m_secret_f011_01", "complete"),
                    ("steam", "m_secret_f011_02", "complete"),
                    ("kakao", "m_secret_f011_01", "failed"),
                    ("steam", "m_uncovered_01", "complete"),
                ],
            )
        )
        run_b = load_run(
            _write_run_jsonl(
                self.root,
                "run_b",
                [
                    ("steam", "m_secret_f011_01", "skipped"),
                    ("steam", "m_secret_f011_02", "complete"),
                    ("kakao", "m_secret_f011_01", "complete"),
                    ("steam", "m_pending_01", "pending"),
                ],
            )
        )
        publish_runs(
            self.conn,
            [run_a, run_b],
            snapshot_id="snap-rich-01",
            metric_version="spark_batch_v1",
        )

        snap = read_snapshot(self.conn)
        opts = options(snap)
        self.assertEqual(opts["map"], ["Erangel_Main", "Miramar_Main"])
        self.assertEqual(opts["mode"], ["duo-fpp", "squad-fpp"])
        self.assertEqual(opts["weapon"], ["WeapAK47_C", "WeapM24_C"])
        self.assertEqual(opts["phase"], ["1", "2"])

        filter_cases = (
            Filters(),
            Filters(source="steam"),
            Filters(map="Erangel_Main"),
            Filters(map="Miramar_Main"),
            Filters(mode="squad-fpp"),
            Filters(date_from=date(2026, 12, 1), date_to=date(2026, 12, 2)),
            Filters(map="Erangel_Main", mode="squad-fpp", date_from=date(2026, 12, 1)),
            Filters(phase="1"),
            Filters(weapon="WeapAK47_C"),
            Filters(kind="human"),
            Filters(kind="bot"),
            Filters(map="NonExistent_Main"),
        )
        total_verified = 0
        for flt in filter_cases:
            oracle = _independent_sql_oracle(self.conn, flt)
            ov_page = overview(snap, flt)
            hist_page = history(snap, flt)
            self.assertEqual(set(ov_page.charts.keys()), set(OVERVIEW_CHARTS.keys()))
            self.assertEqual(set(hist_page.charts.keys()), set(HISTORY_CHARTS.keys()))
            total_verified += self._assert_pages_match_sql_oracle(
                ov_page, hist_page, oracle, flt
            )

        self._evidence["ac1_sql_verified_charts"] = total_verified

    def test_cr011_02_overview_runs_dedup_overlap_zero_vs_missing_and_compat(self):
        """CR-011-02: overview_runs dedup, overlap without duplicating Overview totals, 0 vs null, snapshot compat."""
        matches, failed = _build_rich_fixture_matches()
        # Snapshot 1 without any linked runs (backward compatibility with old snapshots)
        self._publish("snap-compat-old", matches, failed=failed, metric_version="mv_old")
        old_run_rows = fetch(self.conn, "overview_runs")
        self.assertTrue(old_run_rows)
        for row in old_run_rows:
            self.assertIsNone(row["run_id"])
            self.assertIsNone(row["complete_count"])
            self.assertIsNone(row["uncovered_complete_count"])
            self.assertEqual(row["reason"], "run_results_missing")

        snap_old = read_snapshot(self.conn)
        ov_old = overview(snap_old)
        self.assertEqual(ov_old.charts["run_complete"].state, "missing")
        self.assertIsNone(figure(ov_old.charts["run_complete"]))
        self.assertEqual(ov_old.stats["matches"].value, 3)
        self.assertEqual(ov_old.stats["source_bytes"].value, 4000)

        # Snapshot 2 with runs: duplicate identical line in results.jsonl, overlapping match across 2 runs,
        # valid run with 0 complete outcomes, and non-complete outcomes excluded.
        self._publish("snap-with-runs", matches, failed=failed, metric_version="mv_runs")
        p_run1 = _write_run_jsonl(
            self.root,
            "run_01",
            [
                ("steam", "m_secret_f011_01", "complete"),
                ("steam", "m_secret_f011_01", "complete"),  # duplicate identical record
                ("steam", "m_secret_f011_02", "complete"),
                ("kakao", "m_secret_f011_01", "failed"),
                ("steam", "m_outside_99", "complete"),
            ],
        )
        p_run2 = _write_run_jsonl(
            self.root,
            "run_02",
            [
                ("steam", "m_secret_f011_01", "skipped"),  # must NOT count
                ("steam", "m_secret_f011_02", "complete"),  # overlap / repaired pair
                ("kakao", "m_secret_f011_01", "complete"),  # new complete pair
                ("kakao", "m_pend_99", "pending"),  # must NOT count
            ],
        )
        p_run_zero = _write_run_jsonl(
            self.root,
            "run_03_zero",
            [
                ("steam", "m_secret_f011_01", "skipped"),
                ("steam", "m_secret_f011_02", "failed"),
                ("kakao", "m_secret_f011_01", "pending"),
            ],
        )
        p_run_empty = _write_run_jsonl(self.root, "run_04_empty", [])

        runs = [load_run(p) for p in (p_run1, p_run2, p_run_zero, p_run_empty)]
        added = publish_runs(
            self.conn, runs, snapshot_id="snap-with-runs", metric_version="mv_runs"
        )
        self.assertEqual(added, 4)

        # Reloading identical runs is idempotent (0 new, counts unchanged)
        reloaded = publish_runs(
            self.conn, runs, snapshot_id="snap-with-runs", metric_version="mv_runs"
        )
        self.assertEqual(reloaded, 0)

        # Conflicting outcomes within the same run file -> InvalidInput
        p_bad_run = _write_run_jsonl(
            self.root,
            "run_conflict_file",
            [
                ("steam", "m_secret_f011_01", "complete"),
                ("steam", "m_secret_f011_01", "failed"),
            ],
        )
        with self.assertRaises(InvalidInput):
            load_run(p_bad_run)

        # Re-publishing same run_id with changed outcomes -> Conflict
        altered = CollectorRun(
            "run_01", (RunResult("steam", "m_secret_f011_01", "failed"),)
        )
        with self.assertRaises(Conflict):
            publish_runs(
                self.conn,
                [altered],
                snapshot_id="snap-with-runs",
                metric_version="mv_runs",
            )

        # Verify overview_runs counts and non-duplication of serving.overview totals
        snap_runs = read_snapshot(self.conn)
        ov_runs = overview(snap_runs)
        self.assertEqual(ov_runs.stats["matches"].value, 3)
        self.assertEqual(ov_runs.stats["source_bytes"].value, 4000)
        self.assertEqual(ov_runs.stats["event_indices"].value, 14)

        run_pts = {p["label"]: p for p in ov_runs.charts["run_complete"].points}
        self.assertEqual(ov_runs.charts["run_complete"].state, "ok")
        self.assertEqual(run_pts["run_01"]["value"], 2)
        self.assertEqual(run_pts["run_01"]["uncovered"], 1)
        self.assertEqual(run_pts["run_02"]["value"], 2)
        self.assertEqual(run_pts["run_02"]["uncovered"], 0)
        self.assertEqual(run_pts["run_03_zero"]["value"], 0)  # valid 0, not null
        self.assertEqual(run_pts["run_04_empty"]["value"], 0)  # valid 0, not null
        self.assertIsNotNone(figure(ov_runs.charts["run_complete"]))

        # Filter by map=Miramar_Main -> run_01 has 0, run_02 has 1
        ov_miramar = overview(snap_runs, Filters(map="Miramar_Main"))
        miramar_pts = {p["label"]: p["value"] for p in ov_miramar.charts["run_complete"].points}
        self.assertEqual(
            miramar_pts,
            {"run_01": 0, "run_02": 1, "run_03_zero": 0, "run_04_empty": 0},
        )

        # Switch back to old snapshot -> overview_runs returns to null with reason
        self._publish("snap-compat-old", matches, failed=failed, metric_version="mv_old")
        ov_back = overview(read_snapshot(self.conn))
        self.assertEqual(ov_back.charts["run_complete"].state, "missing")
        self.assertIn("run_results_missing", ov_back.charts["run_complete"].note)

        self._evidence["cr011_02_runs_overlap_and_compat"] = True

    def test_cr011_04_history_unknown_and_missing_rate_on_filtered_set_and_missing_bytes(self):
        """CR-011-04: M24 filter excludes unknown from other matches (0, 0%); phase N; missing bytes states."""
        m_m24 = GoldMatch(
            shard="steam",
            match_id="m_cr04_m24",
            revision=_rev("4"),
            map="Erangel_Main",
            mode="squad-fpp",
            start_at="2026-12-01T00:00:00Z",
            end_at="2026-12-01T00:10:00Z",
            source_bytes=1000,
            contributions=(
                Contribution("*", "matches", "*", 1),
                Contribution("1", "team_damage", "1", 1, Decimal("75")),
                Contribution(
                    "1", "weapon_hits", "WeapM24_C", 1, Decimal("75"), subdimension="[50,100)"
                ),
            ),
        )
        m_unknown_only = GoldMatch(
            shard="steam",
            match_id="m_cr04_unknown",
            revision=_rev("5"),
            map="Erangel_Main",
            mode="squad-fpp",
            start_at="2026-12-01T00:00:00Z",
            end_at="2026-12-01T00:10:00Z",
            source_bytes=None,  # missing bytes in same cohort as m_m24
            contributions=(
                Contribution("*", "matches", "*", 1),
                Contribution("2", "team_damage", "1", 1, Decimal("25")),
                Contribution(
                    "2", "weapon_hits", "unknown", 1, Decimal("25"), subdimension="unknown"
                ),
            ),
        )
        self._publish("snap-cr04-a", (m_m24, m_unknown_only))
        snap = read_snapshot(self.conn)

        # Unfiltered: N=2, n=1 known hit, unknown=1, missing_rate=50%
        hist_all = history(snap)
        self.assertEqual(hist_all.match_count, 2)
        self.assertEqual(hist_all.charts["weapon_hits"].n, 1)
        self.assertEqual(hist_all.charts["weapon_hits"].unknown, 1)
        self.assertAlmostEqual(
            hist_all.charts["weapon_hits"].missing_rate, 0.5, places=9
        )

        # CR-011-04 exact scenario: filter weapon=WeapM24_C -> N=1, unknown=0, missing_rate=0%
        hist_m24 = history(snap, Filters(weapon="WeapM24_C"))
        wh_m24 = hist_m24.charts["weapon_hits"]
        self.assertEqual(hist_m24.match_count, 1)
        self.assertEqual(wh_m24.match_count, 1)
        self.assertEqual(wh_m24.state, "ok")
        self.assertEqual(wh_m24.n, 1)
        self.assertEqual(wh_m24.unknown, 0)
        self.assertEqual(wh_m24.missing_rate, 0.0)
        self.assertEqual(
            wh_m24.points,
            ({"label": "WeapM24_C", "numerator": 1, "denominator": 1, "value": 1.0},),
        )

        # Counterexample: a match containing BOTH M24 and an unknown weapon hit keeps its own unknown
        m_mixed = GoldMatch(
            shard="steam",
            match_id="m_cr04_mixed",
            revision=_rev("6"),
            map="Erangel_Main",
            mode="squad-fpp",
            start_at="2026-12-01T00:00:00Z",
            end_at="2026-12-01T00:10:00Z",
            source_bytes=None,
            contributions=(
                Contribution("*", "matches", "*", 1),
                Contribution("1", "team_damage", "1", 2, Decimal("85")),
                Contribution(
                    "1", "weapon_hits", "WeapM24_C", 1, Decimal("75"), subdimension="[50,100)"
                ),
                Contribution(
                    "1", "weapon_hits", "unknown", 1, Decimal("10"), subdimension="unknown"
                ),
            ),
        )
        self._publish("snap-cr04-b", (m_m24, m_unknown_only, m_mixed))
        snap_b = read_snapshot(self.conn)
        hist_m24_b = history(snap_b, Filters(weapon="WeapM24_C"))
        self.assertEqual(hist_m24_b.match_count, 2)
        self.assertEqual(hist_m24_b.charts["weapon_hits"].n, 2)
        self.assertEqual(hist_m24_b.charts["weapon_hits"].unknown, 1)
        self.assertAlmostEqual(
            hist_m24_b.charts["weapon_hits"].missing_rate, 1.0 / 3.0, places=9
        )

        # Phase filter N check
        hist_p1 = history(snap, Filters(phase="1"))
        hist_p2 = history(snap, Filters(phase="2"))
        self.assertEqual(hist_p1.match_count, 1)
        self.assertEqual(hist_p1.removed["phase"], 1)
        self.assertEqual(hist_p2.match_count, 1)
        self.assertEqual(hist_p2.removed["phase"], 1)

        # Missing bytes states:
        # 1) Partial missing bytes (1 known, 1 missing in same cohort) -> state=missing, missing=1
        ov_partial = overview(snap)
        sb_partial = ov_partial.stats["source_bytes"]
        self.assertEqual(sb_partial.value, 1000)
        self.assertEqual(sb_partial.state, "missing")
        self.assertEqual(sb_partial.missing, 1)

        # 2) Unknown number of missing-byte matches (legacy overview row without source_bytes_count)
        legacy_rows = tuple(
            {k: v for k, v in row.items() if k != "source_bytes_count"}
            for row in snap.overview
        )
        snap_legacy_view = replace(snap, overview=legacy_rows)
        ov_unknown_missing = overview(snap_legacy_view)
        sb_unknown = ov_unknown_missing.stats["source_bytes"]
        self.assertEqual(sb_unknown.value, 1000)
        self.assertEqual(sb_unknown.state, "missing")
        self.assertIsNone(sb_unknown.missing)
        self.assertIn("không xác định", sb_unknown.note)

        # 3) All matches missing bytes -> value is None, state=missing, missing=1
        self._publish("snap-cr04-nobytes", (m_unknown_only,))
        ov_nobytes = overview(read_snapshot(self.conn))
        sb_none = ov_nobytes.stats["source_bytes"]
        self.assertIsNone(sb_none.value)
        self.assertEqual(sb_none.state, "missing")
        self.assertEqual(sb_none.missing, 1)

        self._evidence["cr011_04_m24_unknown_missing_rate"] = [
            wh_m24.unknown,
            wh_m24.missing_rate,
        ]
        self._evidence["cr011_04_missing_bytes_states"] = [
            f"partial:{sb_partial.state}:{sb_partial.missing}",
            f"undetermined:{sb_unknown.state}:{sb_unknown.missing}",
            f"all_none:{sb_none.state}:{sb_none.value}",
        ]

    def test_ac2_all_special_states_and_no_fake_zeros(self):
        """AC2: empty, zero_denominator, missing, missing_coordinates, rule_not_run, unsupported_filter never draw fake 0."""
        seen_states = set()

        # 1) Before any snapshot is published -> empty
        empty_snap = read_snapshot(self.conn)
        ov_none = overview(empty_snap)
        hist_none = history(empty_snap)
        for ch in (*ov_none.charts.values(), *hist_none.charts.values()):
            self.assertEqual(ch.state, "empty")
            self.assertEqual(ch.points, ())
            self.assertIsNone(figure(ch))
            seen_states.add(ch.state)

        # 2) Snapshot designed to trigger zero_denominator, missing, missing_coordinates, rule_not_run, unsupported_filter
        m_edge = GoldMatch(
            shard="steam",
            match_id="m_ac2_edge",
            revision=_rev("7"),
            map="Erangel_Main",
            mode="squad-fpp",
            start_at="2026-12-01T00:00:00Z",
            end_at="2026-12-01T00:10:00Z",
            source_bytes=None,
            participants=(
                Participant("p_keyless", None, "1", "unknown", None),
            ),
            quality=(
                # One feature with denominator 0 (input=0), one valid feature (input=2)
                Quality("event", "LogPlayerTakeDamage", True, None, 2, 2, 0),
                Quality("attacker_team", "LogPlayerAttack", False, "no_rows", 0, 0, 0),
            ),
            contributions=(
                Contribution("*", "matches", "*", 1),
                Contribution("1", "team_damage", "1", 1, Decimal("15")),
                Contribution(
                    "1",
                    "weapon_hits",
                    "WeapM24_C",
                    1,
                    Decimal("15"),
                    subdimension="unknown",
                ),
                Contribution("1", "damage_by_distance", "unknown", 1, Decimal("15")),
                Contribution("1", "combat_density", "observed", 1, Decimal("0")),
                Contribution("1", "hits_by_kind", "unknown", 1, None),
                Contribution("1", "kill_location", "unknown", 1, None),
                Contribution("1", "death_location", "unknown", 1, None),
                Contribution("*", "survival", "unknown", 1, None),
            ),
        )
        self._publish("snap-ac2-edge", (m_edge,))
        snap = read_snapshot(self.conn)
        ov = overview(snap)
        hist = history(snap)

        # Missing run info & keyless-only players
        self.assertEqual(ov.charts["run_complete"].state, "missing")
        self.assertIsNone(figure(ov.charts["run_complete"]))
        seen_states.add("missing")
        self.assertIsNone(ov.stats["players"].value)
        self.assertEqual(ov.stats["players"].state, "missing")
        self.assertEqual(ov.stats["players"].missing, 1)

        # Partial zero-denominator in feature_values: None value must NOT be drawn as 0
        fv = ov.charts["feature_values"]
        self.assertEqual(fv.state, "ok")
        fv_map = {p["label"]: p["value"] for p in fv.points}
        self.assertIsNone(fv_map["attacker_team · LogPlayerAttack"])
        fv_fig = self._assert_figure_matches_chart(fv)
        self.assertNotIn("attacker_team · LogPlayerAttack", list(fv_fig.data[0].y))

        # zero_denominator charts
        for z_key in ("weapon_kills", "combat_density", "hit_kinds", "survival"):
            ch = hist.charts[z_key]
            self.assertEqual(ch.state, "zero_denominator", z_key)
            self.assertEqual(ch.points, ())
            self.assertIsNone(figure(ch))
            seen_states.add(ch.state)

        # missing_coordinates charts
        for mc_key in ("damage_by_distance", "kill_location", "death_location"):
            ch = hist.charts[mc_key]
            self.assertEqual(ch.state, "missing_coordinates", mc_key)
            self.assertEqual(ch.n, 0)
            self.assertGreater(ch.unknown, 0)
            self.assertEqual(ch.missing_rate, 1.0)
            self.assertEqual(ch.points, ())
            self.assertIsNone(figure(ch))
            seen_states.add(ch.state)

        # rule_not_run charts
        for r_key in ("first_hit_distance", "third_party"):
            ch = hist.charts[r_key]
            self.assertEqual(ch.state, "rule_not_run", r_key)
            self.assertEqual(ch.points, ())
            self.assertIsNone(figure(ch))
            seen_states.add(ch.state)

        # unsupported_filter checks
        hist_w = history(snap, Filters(weapon="WeapM24_C"))
        for u_key in (
            "damage_histogram",
            "combat_density",
            "hit_kinds",
            "survival",
            "kill_location",
            "death_location",
        ):
            self.assertEqual(hist_w.charts[u_key].state, "unsupported_filter", u_key)
            self.assertIsNone(figure(hist_w.charts[u_key]))
            seen_states.add("unsupported_filter")

        hist_ph = history(snap, Filters(phase="1"))
        self.assertEqual(hist_ph.charts["survival"].state, "unsupported_filter")
        self.assertIsNone(figure(hist_ph.charts["survival"]))

        # Snapshot with no quality rows -> events_by_type, feature_matches, feature_values missing
        m_no_q = GoldMatch(
            shard="steam",
            match_id="m_ac2_noq",
            revision=_rev("8"),
            map="Erangel_Main",
            mode="squad-fpp",
            contributions=(Contribution("*", "matches", "*", 1),),
        )
        self._publish("snap-ac2-noq", (m_no_q,))
        ov_noq = overview(read_snapshot(self.conn))
        for m_key in ("events_by_type", "feature_matches", "feature_values"):
            self.assertEqual(ov_noq.charts[m_key].state, "missing")
            self.assertIsNone(figure(ov_noq.charts[m_key]))

        expected_states = {
            "empty",
            "zero_denominator",
            "missing",
            "missing_coordinates",
            "rule_not_run",
            "unsupported_filter",
        }
        self.assertEqual(seen_states, expected_states)
        self._evidence["ac2_special_states_verified"] = sorted(seen_states)

    def test_ac3_snapshot_switch_consistency_no_api_no_bronze_and_rbac(self):
        """AC3: snapshot switch updates all tabs with matching version; no Bronze read; no API calls; wwdm_reader RBAC."""
        matches_v1, failed_v1 = _build_rich_fixture_matches()
        self._publish(
            "snap-ac3-v1",
            matches_v1,
            failed=failed_v1,
            metric_version="mv_1.0",
            batch_id="batch-v1",
        )
        run_v1 = load_run(
            _write_run_jsonl(
                self.root,
                "run_v1",
                [("steam", "m_secret_f011_01", "complete")],
            )
        )
        publish_runs(
            self.conn, [run_v1], snapshot_id="snap-ac3-v1", metric_version="mv_1.0"
        )

        # Create Bronze files and revoke all read permissions (chmod 000)
        bronze_dir = self.root / "bronze"
        bronze_files = [
            bronze_dir / "matches" / "steam" / "m_secret_f011_01.json",
            bronze_dir / "telemetry" / "steam" / "m_secret_f011_01.json",
            bronze_dir / "manifests" / "steam" / "m_secret_f011_01.json",
        ]
        for path in bronze_files:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text('{"canary":"RAW_BRONZE_MUST_NOT_BE_READ"}', encoding="utf-8")

        locked_dirs = sorted(
            {p.parent for p in bronze_files} | {bronze_dir},
            key=lambda p: len(p.parts),
            reverse=True,
        )

        def _unlock_bronze():
            for d in reversed(locked_dirs):
                if d.exists():
                    os.chmod(d, 0o700)
            for f in bronze_files:
                if f.exists():
                    os.chmod(f, 0o600)

        self.addCleanup(_unlock_bronze)
        for f in bronze_files:
            os.chmod(f, 0o000)
        for d in locked_dirs:
            os.chmod(d, 0o000)

        if os.geteuid() != 0:
            with self.assertRaises(PermissionError):
                bronze_files[0].read_bytes()

        bronze_prefix = str(bronze_dir.resolve())
        real_open = builtins.open

        def _guarded_open(file, *args, **kwargs):
            try:
                resolved = str(Path(os.fspath(file)).resolve())
            except (TypeError, OSError):
                resolved = ""
            if resolved.startswith(bronze_prefix):
                raise AssertionError(f"Dashboard attempted to read Bronze path: {resolved}")
            return real_open(file, *args, **kwargs)

        def _forbid_network(*args, **kwargs):
            raise AssertionError("Dashboard attempted an external HTTP/API call")

        with (
            patch.object(builtins, "open", side_effect=_guarded_open),
            patch.object(urllib.request, "urlopen", side_effect=_forbid_network),
            patch.object(
                http.client.HTTPConnection, "request", side_effect=_forbid_network
            ),
            patch.object(
                http.client.HTTPSConnection, "request", side_effect=_forbid_network
            ),
        ):
            s1 = read_snapshot(self.conn)
            ov1, h1 = overview(s1), history(s1)
            for ch in (*ov1.charts.values(), *h1.charts.values()):
                figure(ch)

            self.assertEqual(ov1.provenance["snapshot_id"], "snap-ac3-v1")
            self.assertEqual(h1.provenance["snapshot_id"], "snap-ac3-v1")
            self.assertEqual(ov1.provenance["metric_version"], "mv_1.0")
            self.assertEqual(h1.provenance["metric_version"], "mv_1.0")
            self.assertEqual(ov1.provenance["generation"], h1.provenance["generation"])
            self.assertEqual(ov1.match_count, 3)

            # Publish Snapshot V2 with completely different cohort, version, and run
            m_v2 = GoldMatch(
                shard="steam",
                match_id="m_v2_only",
                revision=_rev("9"),
                map="Savage_Main",
                mode="solo-fpp",
                start_at="2026-12-10T00:00:00Z",
                end_at="2026-12-10T00:10:00Z",
                source_bytes=9999,
                participants=(Participant("p_v2", "pk_v2_unique", "1", "human", 500.0),),
                quality=(Quality("event", "LogPlayerTakeDamage", True, None, 9, 9, 0),),
                contributions=(
                    Contribution("*", "matches", "*", 1),
                    Contribution("1", "team_damage", "1", 3, Decimal("99")),
                    Contribution(
                        "1",
                        "weapon_hits",
                        "WeapAWM_C",
                        3,
                        Decimal("99"),
                        subdimension="[100,200)",
                    ),
                    Contribution("1", "damage_histogram", "[25,50)", 3, Decimal("99")),
                    Contribution(
                        "1", "damage_by_distance", "[100,200)", 3, Decimal("99")
                    ),
                ),
            )
            self._publish(
                "snap-ac3-v2",
                (m_v2,),
                metric_version="mv_2.0",
                batch_id="batch-v2",
            )
            run_v2 = load_run(
                _write_run_jsonl(
                    self.root,
                    "run_v2",
                    [("steam", "m_v2_only", "complete")],
                )
            )
            publish_runs(
                self.conn, [run_v2], snapshot_id="snap-ac3-v2", metric_version="mv_2.0"
            )

            s2 = read_snapshot(self.conn)
            ov2, h2 = overview(s2), history(s2)
            for ch in (*ov2.charts.values(), *h2.charts.values()):
                figure(ch)

            self.assertEqual(ov2.provenance["snapshot_id"], "snap-ac3-v2")
            self.assertEqual(h2.provenance["snapshot_id"], "snap-ac3-v2")
            self.assertEqual(ov2.provenance["metric_version"], "mv_2.0")
            self.assertEqual(h2.provenance["metric_version"], "mv_2.0")
            self.assertEqual(ov2.provenance["generation"], 2)
            self.assertEqual(h2.provenance["generation"], 2)
            self.assertEqual(ov2.match_count, 1)
            self.assertEqual(h2.match_count, 1)
            self.assertEqual(ov2.stats["source_bytes"].value, 9999)
            self.assertEqual(
                [p["label"] for p in ov2.charts["run_complete"].points], ["run_v2"]
            )
            self.assertEqual(
                [p["label"] for p in h2.charts["weapon_hits"].points], ["WeapAWM_C"]
            )

        # RBAC verification for wwdm_reader
        denied = 0
        for forbidden_sql in (
            "SELECT count(*) FROM collection.runs",
            "SELECT count(*) FROM collection.run_results",
            "DELETE FROM serving.snapshots",
            "UPDATE serving.active_snapshot SET generation = 999",
        ):
            with self.assertRaises(errors.InsufficientPrivilege):
                with self.conn.transaction():
                    self.conn.execute("SET LOCAL ROLE wwdm_reader")
                    self.conn.execute(forbidden_sql)
            denied += 1

        # Confirm wwdm_reader CAN read serving.overview_runs
        with self.conn.transaction():
            self.conn.execute("SET LOCAL ROLE wwdm_reader")
            cnt = self.conn.execute(
                "SELECT count(*) FROM serving.overview_runs"
            ).fetchone()[0]
            self.assertGreater(cnt, 0)

        self._evidence["ac3_snapshot_switch_versions"] = [
            f"{ov1.provenance['snapshot_id']}:{ov1.provenance['metric_version']}",
            f"{ov2.provenance['snapshot_id']}:{ov2.provenance['metric_version']}",
        ]
        self._evidence["ac3_bronze_blocked_and_zero_api_calls"] = True
        self._evidence["ac3_reader_rbac_denied_ops"] = denied

    def test_ac4_quality_unknown_provenance_no_id_leak_and_streamlit_app(self):
        """AC4: quality, unknown & provenance shown; zero raw ID/key leaks across Pages, Figures & Streamlit AppTest."""
        matches, failed = _build_rich_fixture_matches()
        self._publish(
            "snap-ac4-v1",
            matches,
            failed=failed,
            metric_version="mv_ac4_1",
            batch_id="batch-ac4-1",
        )
        run_a = load_run(
            _write_run_jsonl(
                self.root,
                "run_ac4",
                [
                    ("steam", "m_secret_f011_01", "complete"),
                    ("steam", "m_secret_f011_02", "complete"),
                    ("kakao", "m_secret_f011_01", "complete"),
                ],
            )
        )
        publish_runs(
            self.conn, [run_a], snapshot_id="snap-ac4-v1", metric_version="mv_ac4_1"
        )

        secret_canaries = (
            "m_secret_f011_01",
            "m_secret_f011_02",
            "m_secret_failed_01",
            "pk_secret_shared",
            "pk_secret_bot1",
            "part_secret_1a",
            "part_secret_1b",
            "part_secret_1c",
            "part_secret_2a",
            "part_secret_3a",
        )

        snap = read_snapshot(self.conn)
        ov, hist = overview(snap), history(snap)

        # Verify provenance & quality fields exist
        prov = ov.provenance
        self.assertEqual(prov["snapshot_id"], "snap-ac4-v1")
        self.assertEqual(prov["metric_version"], "mv_ac4_1")
        self.assertEqual(prov["definition"], DEFINITION)
        self.assertEqual(prov["batch_id"], "batch-ac4-1")
        self.assertEqual(prov["bins_version"], "bins_v1")
        self.assertIsNotNone(prov["published_at"])
        self.assertEqual(prov["failed"], {"normalize: corrupt_telemetry": 1})
        self.assertEqual(ov.charts["events_by_type"].unknown, 1)
        self.assertEqual(ov.charts["events_by_type"].excluded, {"missing_time": 1})

        # Serialize all Pages, Charts, and Figures and scan for any canary leak
        serialized_blobs = [
            json.dumps(prov, default=str),
            json.dumps(
                {k: v.__dict__ for k, v in ov.stats.items()}, default=str
            ),
        ]
        for ch in (*ov.charts.values(), *hist.charts.values()):
            serialized_blobs.append(json.dumps(ch.__dict__, default=str))
            fig = figure(ch)
            if fig is not None:
                serialized_blobs.append(json.dumps(fig.to_dict(), default=str))
                serialized_blobs.append(_figure_to_svg(fig).decode("utf-8"))

        # End-to-end Streamlit AppTest: initial load, filter, and snapshot switch reload
        app_path = str(REPO_ROOT / "apps" / "dashboard" / "app.py")
        with patch.dict(os.environ, {"WWDM_PG_DSN": self.dsn}):
            at = AppTest.from_file(app_path)
            at.run(timeout=30)
            self.assertEqual(len(at.exception), 0, f"AppTest exception: {at.exception}")
            self.assertEqual(len(at.error), 0, f"AppTest error: {at.error}")

            app_text = self._collect_apptest_text(at)
            self.assertIn("snap-ac4-v1", app_text)
            self.assertIn("mv_ac4_1", app_text)
            self.assertIn("bins_v1", app_text)
            self.assertIn("unknown =", app_text)
            self.assertIn("tỷ lệ thiếu =", app_text)
            self.assertIn("normalize: corrupt_telemetry", app_text)
            serialized_blobs.append(app_text)

            # Filter map in sidebar -> N updates from 3 to 2
            at.sidebar.selectbox(key="map").select("Erangel_Main").run(timeout=30)
            self.assertEqual(len(at.exception), 0)
            filtered_text = self._collect_apptest_text(at)
            self.assertIn("N = 2 trận distinct", filtered_text)
            serialized_blobs.append(filtered_text)

            # Reset filter, switch snapshot in PostgreSQL, click reload button -> UI updates
            at.sidebar.selectbox(key="map").select("Tất cả").run(timeout=30)
            self._publish(
                "snap-ac4-v2",
                (matches[0],),
                metric_version="mv_ac4_2",
                batch_id="batch-ac4-2",
            )
            at.sidebar.button[0].click().run(timeout=30)
            self.assertEqual(len(at.exception), 0)
            reloaded_text = self._collect_apptest_text(at)
            self.assertIn("snap-ac4-v2", reloaded_text)
            self.assertIn("mv_ac4_2", reloaded_text)
            self.assertIn("N = 1 trận distinct", reloaded_text)
            serialized_blobs.append(reloaded_text)

        # Verify DB connection error redaction (secret password & host must not leak)
        bad_dsn = (
            "postgresql://qa_user:PG_SECRET_CANARY_PW_999@127.0.0.1:1/"
            "missing_db?connect_timeout=1"
        )
        with patch.dict(os.environ, {"WWDM_PG_DSN": bad_dsn}):
            at_err = AppTest.from_file(app_path)
            at_err.run(timeout=30)
            self.assertEqual(len(at_err.exception), 0)
            self.assertEqual(len(at_err.error), 1)
            err_msg = at_err.error[0].value
            self.assertIn("Không đọc được PostgreSQL", err_msg)
            self.assertNotIn("PG_SECRET_CANARY_PW_999", err_msg)
            self.assertNotIn("127.0.0.1", err_msg)

        combined = "\n".join(serialized_blobs)
        leaks = [canary for canary in secret_canaries if canary in combined]
        self.assertEqual(leaks, [], f"Leaked raw identifiers: {leaks}")

        self._evidence["ac4_canaries_checked"] = len(secret_canaries)
        self._evidence["ac4_leaks_found"] = len(leaks)
        self._evidence["ac4_streamlit_apptest_passed"] = True

    def test_cr011_05_history_provenance_per_tab_after_filters(self):
        """CR-011-05 (AC4): Overview and History show distinct per-tab freshness & sources after History-only filters."""
        # Two matches on the same map & mode, different dates (Dec 1 vs Dec 2) and sources (steam vs tournament).
        m_m24 = GoldMatch(
            shard="steam",
            match_id="m_cr05_m24_secret",
            revision=_rev("d"),
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            created_at="2026-12-01T09:55:00Z",
            start_at="2026-12-01T10:00:00Z",
            end_at="2026-12-01T10:15:00Z",
            source_bytes=1100,
            contributions=(
                Contribution("*", "matches", "*", 1),
                Contribution("1", "team_damage", "1", 1, Decimal("75")),
                Contribution(
                    "1",
                    "weapon_hits",
                    "WeapM24_C",
                    1,
                    Decimal("75"),
                    subdimension="[50,100)",
                ),
            ),
        )
        m_ak = GoldMatch(
            shard="tournament",
            match_id="m_cr05_ak_secret",
            revision=_rev("e"),
            source_type="tournament",
            tournament_id="t_cr05_secret",
            map="Erangel_Main",
            mode="squad-fpp",
            created_at="2026-12-02T09:55:00Z",
            start_at="2026-12-02T10:00:00Z",
            end_at="2026-12-02T10:15:00Z",
            source_bytes=1300,
            contributions=(
                Contribution("*", "matches", "*", 1),
                Contribution("2", "team_damage", "1", 1, Decimal("45")),
                Contribution(
                    "2",
                    "weapon_hits",
                    "WeapAK47_C",
                    1,
                    Decimal("45"),
                    subdimension="[0,50)",
                ),
            ),
        )
        self._publish(
            "snap-cr011-05",
            (m_m24, m_ak),
            metric_version="mv_cr05",
            batch_id="batch-cr05",
        )
        snap = read_snapshot(self.conn)

        # 1) Model check: filtering weapon=WeapM24_C narrows History only.
        flt_m24 = Filters(weapon="WeapM24_C")
        ov_m24 = overview(snap, flt_m24)
        hist_m24 = history(snap, flt_m24)

        self.assertEqual(ov_m24.match_count, 2)
        self.assertEqual(ov_m24.provenance["latest_match_date"], date(2026, 12, 2))
        self.assertEqual(ov_m24.provenance["sources"], {"steam": 1, "tournament": 1})

        self.assertEqual(hist_m24.match_count, 1)
        self.assertEqual(hist_m24.provenance["latest_match_date"], date(2026, 12, 1))
        self.assertEqual(hist_m24.provenance["sources"], {"steam": 1})

        # 2) Independent counterexample: filtering weapon=WeapAK47_C keeps only Dec 2 tournament match in History.
        flt_ak = Filters(weapon="WeapAK47_C")
        ov_ak = overview(snap, flt_ak)
        hist_ak = history(snap, flt_ak)
        self.assertEqual(ov_ak.match_count, 2)
        self.assertEqual(ov_ak.provenance["sources"], {"steam": 1, "tournament": 1})
        self.assertEqual(hist_ak.match_count, 1)
        self.assertEqual(hist_ak.provenance["latest_match_date"], date(2026, 12, 2))
        self.assertEqual(hist_ak.provenance["sources"], {"tournament": 1})

        # 3) Boundary counterexample: disjoint History filter (WeapM24_C + phase 2) -> empty History provenance only.
        flt_empty = Filters(weapon="WeapM24_C", phase="2")
        ov_emp = overview(snap, flt_empty)
        hist_emp = history(snap, flt_empty)
        self.assertEqual(ov_emp.match_count, 2)
        self.assertEqual(ov_emp.provenance["latest_match_date"], date(2026, 12, 2))
        self.assertEqual(ov_emp.provenance["sources"], {"steam": 1, "tournament": 1})
        self.assertEqual(hist_emp.match_count, 0)
        self.assertIsNone(hist_emp.provenance["latest_match_date"])
        self.assertEqual(hist_emp.provenance["sources"], {})

        # 4) End-to-end Streamlit UI check: verify both tabs render separate provenance after filter.
        def _single_line(text, prefix):
            found = [ln for ln in text.splitlines() if prefix in ln]
            self.assertEqual(len(found), 1, f"Expected 1 line containing {prefix!r}, got {found}")
            return found[0]

        app_path = str(REPO_ROOT / "apps" / "dashboard" / "app.py")
        with patch.dict(os.environ, {"WWDM_PG_DSN": self.dsn}):
            at = AppTest.from_file(app_path)
            at.run(timeout=30)
            self.assertEqual(len(at.exception), 0, f"AppTest exception: {at.exception}")
            self.assertEqual(len(at.tabs), 2)
            self.assertEqual(at.tabs[0].label, "Tổng quan")
            self.assertEqual(at.tabs[1].label, "Lịch sử")

            # Select M24 -> Overview stays N=2 / 2026-12-02 / both sources; History becomes N=1 / 2026-12-01 / steam 1.
            at.sidebar.selectbox(key="weapon").select("WeapM24_C").run(timeout=30)
            self.assertEqual(len(at.exception), 0, f"AppTest exception: {at.exception}")
            ov_text = self._collect_apptest_text(at.tabs[0])
            hist_text = self._collect_apptest_text(at.tabs[1])

            self.assertIn("N = 2 trận distinct", ov_text)
            ov_fresh = _single_line(ov_text, "trận mới nhất sau lọc")
            self.assertIn("trận mới nhất sau lọc 2026-12-02", ov_fresh)
            ov_src = _single_line(ov_text, "Trận theo nguồn:")
            self.assertIn("steam 1", ov_src)
            self.assertIn("tournament 1", ov_src)

            self.assertIn("N = 1 trận distinct", hist_text)
            hist_fresh = _single_line(hist_text, "trận mới nhất sau lọc")
            self.assertIn("trận mới nhất sau lọc 2026-12-01", hist_fresh)
            self.assertNotIn("2026-12-02", hist_fresh)
            hist_src = _single_line(hist_text, "Trận theo nguồn:")
            self.assertEqual(hist_src, "Trận theo nguồn: steam 1")
            self.assertNotIn("tournament", hist_src)

            # No raw ID leaks in either tab
            for canary in ("m_cr05_m24_secret", "m_cr05_ak_secret", "t_cr05_secret"):
                self.assertNotIn(canary, ov_text)
                self.assertNotIn(canary, hist_text)

            # Add phase=2 -> History becomes empty (N=0, None, không) while Overview still shows 2 matches & 2026-12-02.
            at.sidebar.selectbox(key="phase").select("2").run(timeout=30)
            self.assertEqual(len(at.exception), 0, f"AppTest exception: {at.exception}")
            ov_text2 = self._collect_apptest_text(at.tabs[0])
            hist_text2 = self._collect_apptest_text(at.tabs[1])

            self.assertIn("N = 2 trận distinct", ov_text2)
            self.assertIn(
                "trận mới nhất sau lọc 2026-12-02",
                _single_line(ov_text2, "trận mới nhất sau lọc"),
            )
            self.assertIn("N = 0 trận distinct", hist_text2)
            hist_fresh2 = _single_line(hist_text2, "trận mới nhất sau lọc")
            self.assertIn("trận mới nhất sau lọc None", hist_fresh2)
            self.assertNotIn("2026-12-02", hist_fresh2)
            self.assertNotIn("2026-12-01", hist_fresh2)
            self.assertEqual(
                _single_line(hist_text2, "Trận theo nguồn:"),
                "Trận theo nguồn: không",
            )

        self._evidence["cr011_05_overview_vs_history_m24"] = {
            "overview": [
                ov_m24.match_count,
                str(ov_m24.provenance["latest_match_date"]),
                ov_m24.provenance["sources"],
            ],
            "history": [
                hist_m24.match_count,
                str(hist_m24.provenance["latest_match_date"]),
                hist_m24.provenance["sources"],
            ],
        }
        self._evidence["cr011_05_apptest_tabs_verified"] = True

    def test_cr011_06_per_feature_quality_rates_reasons_zero_denom_and_ui(self):
        """CR-011-06 (AC4): per-feature eligible/rejected counts, missing_rate, reasons, null for 0 denom, and UI."""
        # Part A: Exact review fixture (4 Hits, attacker_team 2/4 accepted, 2/4 rejected, reason no_team=2)
        # plus a 0-denominator feature/event_type boundary (weapon_id / Kill with 0/0).
        m_single = GoldMatch(
            shard="steam",
            match_id="m_cr06_single_secret",
            revision=_rev("d"),
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            start_at="2026-12-01T10:00:00Z",
            end_at="2026-12-01T10:15:00Z",
            source_bytes=1000,
            quality=(
                Quality("attacker_team", "Hit", True, "no_team=2", 4, 2, 2),
                Quality("weapon_id", "Kill", False, "no_kills", 0, 0, 0),
            ),
            contributions=(
                Contribution("*", "matches", "*", 1),
                Contribution("1", "team_damage", "1", 4, Decimal("40")),
                Contribution(
                    "1",
                    "weapon_hits",
                    "WeapM24_C",
                    4,
                    Decimal("40"),
                    subdimension="[0,50)",
                ),
            ),
        )
        self._publish("snap-cr011-06-single", (m_single,), metric_version="mv_cr06_1")
        snap = read_snapshot(self.conn)
        ov = overview(snap)

        fv = ov.charts["feature_values"]
        fm = ov.charts["feature_matches"]
        self.assertEqual(fv.state, "ok")
        self.assertEqual(fm.state, "ok")

        fv_by_label = {p["label"]: p for p in fv.points}
        fm_by_label = {p["label"]: p for p in fm.points}

        # Exact expected values for attacker_team · Hit
        pt_at_v = fv_by_label["attacker_team · Hit"]
        self.assertEqual(pt_at_v["numerator"], 2)
        self.assertEqual(pt_at_v["denominator"], 4)
        self.assertAlmostEqual(pt_at_v["value"], 0.5, places=9)
        self.assertEqual(pt_at_v["missing"], 2)
        self.assertAlmostEqual(pt_at_v["missing_rate"], 0.5, places=9)
        self.assertEqual(pt_at_v["reasons"], "no_team=2")

        pt_at_m = fm_by_label["attacker_team · Hit"]
        self.assertEqual(pt_at_m["numerator"], 1)
        self.assertEqual(pt_at_m["denominator"], 1)
        self.assertAlmostEqual(pt_at_m["value"], 1.0, places=9)
        self.assertEqual(pt_at_m["missing"], 0)
        self.assertAlmostEqual(pt_at_m["missing_rate"], 0.0, places=9)
        self.assertEqual(pt_at_m["reasons"], "")

        # Zero denominator boundary: weapon_id · Kill has null value and null missing_rate (never 0.0)
        pt_wk_v = fv_by_label["weapon_id · Kill"]
        self.assertEqual(pt_wk_v["numerator"], 0)
        self.assertEqual(pt_wk_v["denominator"], 0)
        self.assertIsNone(pt_wk_v["value"])
        self.assertEqual(pt_wk_v["missing"], 0)
        self.assertIsNone(pt_wk_v["missing_rate"])
        self.assertEqual(pt_wk_v["reasons"], "")

        pt_wk_m = fm_by_label["weapon_id · Kill"]
        self.assertEqual(pt_wk_m["numerator"], 0)
        self.assertEqual(pt_wk_m["denominator"], 1)
        self.assertAlmostEqual(pt_wk_m["value"], 0.0, places=9)
        self.assertEqual(pt_wk_m["missing"], 1)
        self.assertAlmostEqual(pt_wk_m["missing_rate"], 1.0, places=9)
        self.assertEqual(pt_wk_m["reasons"], "no_kills=1")

        # Figure draws attacker_team · Hit (0.5) and omits 0-denominator weapon_id · Kill
        fv_fig = self._assert_figure_matches_chart(fv)
        self.assertEqual(list(fv_fig.data[0].y), ["attacker_team · Hit"])
        self.assertAlmostEqual(float(fv_fig.data[0].x[0]), 0.5, places=9)

        # End-to-end Streamlit UI check on Overview tab
        app_path = str(REPO_ROOT / "apps" / "dashboard" / "app.py")
        with patch.dict(os.environ, {"WWDM_PG_DSN": self.dsn}):
            at = AppTest.from_file(app_path)
            at.run(timeout=30)
            self.assertEqual(len(at.exception), 0, f"AppTest exception: {at.exception}")
            ov_texts = [el.value for el in at.tabs[0].text]
            hdr = "N = 1 · chất lượng theo feature · event_type:"
            hdr_idxs = [i for i, txt in enumerate(ov_texts) if txt == hdr]
            self.assertEqual(
                len(hdr_idxs),
                2,
                f"Expected per-feature quality headers for feature_matches and feature_values, got {ov_texts}",
            )
            fm_ui_block = ov_texts[hdr_idxs[0] + 1]
            fv_ui_block = ov_texts[hdr_idxs[1] + 1]

            self.assertIn(
                "attacker_team · Hit: đủ điều kiện 1/1 · thiếu 0/1 (0.0%) · loại: không",
                fm_ui_block,
            )
            self.assertIn(
                "weapon_id · Kill: đủ điều kiện 0/1 · thiếu 1/1 (100.0%) · loại: no_kills=1",
                fm_ui_block,
            )

            self.assertIn(
                "attacker_team · Hit: đủ điều kiện 2/4 · thiếu 2/4 (50.0%) · loại: no_team=2",
                fv_ui_block,
            )
            self.assertIn(
                "weapon_id · Kill: đủ điều kiện 0/0 · thiếu 0/0 (thiếu dữ liệu) · loại: không",
                fv_ui_block,
            )
            self.assertNotIn("tỷ lệ thiếu = không có", fv_ui_block)
            wk_line = [
                ln for ln in fv_ui_block.splitlines() if ln.startswith("weapon_id · Kill:")
            ][0]
            self.assertNotIn("0.0%", wk_line)
            self.assertNotIn("m_cr06_single_secret", self._collect_apptest_text(at))

        # Part B: All-zero-denominator snapshot -> feature_values state=zero_denominator, no figure, UI warns
        m_zero_only = GoldMatch(
            shard="steam",
            match_id="m_cr06_zero_only",
            revision=_rev("e"),
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            start_at="2026-12-01T10:00:00Z",
            end_at="2026-12-01T10:10:00Z",
            quality=(Quality("weapon_id", "Kill", False, "no_kills", 0, 0, 0),),
            contributions=(Contribution("*", "matches", "*", 1),),
        )
        self._publish("snap-cr011-06-zero", (m_zero_only,), metric_version="mv_cr06_2")
        ov_zero = overview(read_snapshot(self.conn))
        fv_zero = ov_zero.charts["feature_values"]
        self.assertEqual(fv_zero.state, "zero_denominator")
        self.assertIsNone(figure(fv_zero))
        self.assertEqual(len(fv_zero.points), 1)
        self.assertIsNone(fv_zero.points[0]["value"])
        self.assertIsNone(fv_zero.points[0]["missing_rate"])

        with patch.dict(os.environ, {"WWDM_PG_DSN": self.dsn}):
            at_zero = AppTest.from_file(app_path)
            at_zero.run(timeout=30)
            self.assertEqual(len(at_zero.exception), 0)
            ov_zero_warnings = [w.value for w in at_zero.tabs[0].warning]
            self.assertIn("Thiếu dữ liệu, mẫu số bằng 0", ov_zero_warnings)
            ov_zero_text = self._collect_apptest_text(at_zero.tabs[0])
            self.assertIn(
                "weapon_id · Kill: đủ điều kiện 0/0 · thiếu 0/0 (thiếu dữ liệu) · loại: không",
                ov_zero_text,
            )

        # Part C: Independent counterexample — multi-match aggregation, multi-reason, distinct event_types,
        # ROLE_OF_FEATURE missing-role expansion, and true 0.0% vs None.
        m_agg1 = GoldMatch(
            shard="steam",
            match_id="m_cr06_agg1",
            revision=_rev("f"),
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            start_at="2026-12-01T10:00:00Z",
            end_at="2026-12-01T10:15:00Z",
            quality=(
                Quality("event", "Hit", True, None, 4, 4, 0),
                Quality("event", "Kill", True, None, 2, 2, 0),
                Quality("attacker_team", "Hit", True, "no_team=2", 4, 2, 2),
                Quality("attacker_team", "Kill", True, None, 2, 2, 0),
            ),
            contributions=(Contribution("*", "matches", "*", 1),),
        )
        m_agg2 = GoldMatch(
            shard="steam",
            match_id="m_cr06_agg2",
            revision=_rev("0"),
            source_type="steam",
            map="Erangel_Main",
            mode="squad-fpp",
            start_at="2026-12-02T10:00:00Z",
            end_at="2026-12-02T10:15:00Z",
            quality=(
                Quality("event", "Hit", True, None, 5, 5, 0),
                Quality("event", "Kill", True, None, 3, 3, 0),
                Quality("attacker_team", "Hit", False, "no_team=1;invalid_roster=2", 5, 2, 3),
                # Intentionally omits attacker_team for Kill -> ROLE_OF_FEATURE expands 3 missing Kill rows.
            ),
            contributions=(Contribution("*", "matches", "*", 1),),
        )
        self._publish("snap-cr011-06-agg", (m_agg1, m_agg2), metric_version="mv_cr06_3")
        ov_agg = overview(read_snapshot(self.conn))
        fv_agg = {p["label"]: p for p in ov_agg.charts["feature_values"].points}
        fm_agg = {p["label"]: p for p in ov_agg.charts["feature_matches"].points}

        # attacker_team · Hit aggregates across both matches: 4/9 accepted, 5/9 rejected, combined reasons
        self.assertEqual(fv_agg["attacker_team · Hit"]["numerator"], 4)
        self.assertEqual(fv_agg["attacker_team · Hit"]["denominator"], 9)
        self.assertEqual(fv_agg["attacker_team · Hit"]["missing"], 5)
        self.assertAlmostEqual(fv_agg["attacker_team · Hit"]["value"], 4.0 / 9.0, places=9)
        self.assertAlmostEqual(
            fv_agg["attacker_team · Hit"]["missing_rate"], 5.0 / 9.0, places=9
        )
        self.assertEqual(
            fv_agg["attacker_team · Hit"]["reasons"], "invalid_roster=2; no_team=3"
        )
        self.assertEqual(
            fm_agg["attacker_team · Hit"]["reasons"], "invalid_roster=1; no_team=1"
        )

        # attacker_team · Kill stays separate from Hit and expands missing role from m_agg2 (3 Kill events)
        self.assertEqual(fv_agg["attacker_team · Kill"]["numerator"], 2)
        self.assertEqual(fv_agg["attacker_team · Kill"]["denominator"], 5)
        self.assertEqual(fv_agg["attacker_team · Kill"]["missing"], 3)
        self.assertAlmostEqual(
            fv_agg["attacker_team · Kill"]["missing_rate"], 3.0 / 5.0, places=9
        )
        self.assertEqual(fv_agg["attacker_team · Kill"]["reasons"], "no_attacker=3")
        self.assertEqual(fm_agg["attacker_team · Kill"]["reasons"], "no_attacker=1")

        # True 0.0% missing_rate on event · Hit (9/9) is distinct from None
        self.assertEqual(fv_agg["event · Hit"]["numerator"], 9)
        self.assertEqual(fv_agg["event · Hit"]["denominator"], 9)
        self.assertEqual(fv_agg["event · Hit"]["missing"], 0)
        self.assertEqual(fv_agg["event · Hit"]["missing_rate"], 0.0)
        self.assertEqual(fv_agg["event · Hit"]["reasons"], "")

        # Independent SQL confirmation on serving.quality
        with self.conn.cursor() as cur:
            sql_in, sql_acc, sql_rej = cur.execute(
                """
                SELECT sum(q.input_count), sum(q.accepted_count), sum(q.rejected_count)
                FROM serving.active_snapshot a
                JOIN serving.quality q USING (load_id)
                WHERE q.feature = 'attacker_team' AND q.event_type = 'Hit'
                """
            ).fetchone()
        self.assertEqual((sql_in, sql_acc, sql_rej), (9, 4, 5))

        self._evidence["cr011_06_attacker_team_hit_values"] = [
            pt_at_v["numerator"],
            pt_at_v["denominator"],
            pt_at_v["missing"],
            pt_at_v["missing_rate"],
            pt_at_v["reasons"],
        ]
        self._evidence["cr011_06_zero_denom_rates"] = [
            pt_wk_v["value"],
            pt_wk_v["missing_rate"],
        ]
        self._evidence["cr011_06_apptest_verified"] = True

    def _collect_apptest_text(self, at):
        chunks = []
        for attr in ("title", "header", "subheader", "text", "markdown", "info", "warning", "error"):
            for elem in getattr(at, attr, ()):
                chunks.append(str(getattr(elem, "value", "")))
        for elem in getattr(at, "metric", ()):
            chunks.append(
                f"{getattr(elem, 'label', '')} {getattr(elem, 'value', '')} "
                f"{getattr(elem, 'delta', '')}"
            )
        for elem in getattr(at, "dataframe", ()):
            df = getattr(elem, "value", None)
            if df is not None:
                chunks.append(df.to_string())
        return "\n".join(chunks)

    def test_qa_gap_011_01_export_fixture_svgs_and_manifest(self):
        """QA-GAP-011-01: export all fixture chart SVGs and manifest.json (16-hex svg_sha256); temp fallback when unset."""
        matches, failed = _build_rich_fixture_matches()
        self._publish("snap-svg-fixture", matches, failed=failed)
        run_a = load_run(
            _write_run_jsonl(
                self.root,
                "run_svg_a",
                [
                    ("steam", "m_secret_f011_01", "complete"),
                    ("steam", "m_secret_f011_02", "complete"),
                ],
            )
        )
        run_b = load_run(
            _write_run_jsonl(
                self.root,
                "run_svg_b",
                [("kakao", "m_secret_f011_01", "complete")],
            )
        )
        publish_runs(
            self.conn,
            [run_a, run_b],
            snapshot_id="snap-svg-fixture",
            metric_version="spark_batch_v1",
        )

        snap = read_snapshot(self.conn)
        pages = {"overview": overview(snap), "history": history(snap)}

        def _export_to_dir(artifact_root):
            out_dir = Path(artifact_root) / "task011_fixture_figures"
            out_dir.mkdir(parents=True, exist_ok=True)
            manifest = {}
            for section, chart_key in EXPECTED_FIXTURE_SVG_SPECS:
                chart = pages[section].charts[chart_key]
                fig = self._assert_figure_matches_chart(chart)
                self.assertIsNotNone(fig)
                svg_bytes = _figure_to_svg(fig)
                root_el = ET.fromstring(svg_bytes)
                self.assertTrue(root_el.tag.endswith("svg"))
                self.assertGreater(len(svg_bytes), 200)

                stem = f"{section}_{chart_key}"
                svg_path = out_dir / f"{stem}.svg"
                svg_path.write_bytes(svg_bytes)
                digest16 = hashlib.sha256(svg_bytes).hexdigest()[:16]
                manifest[stem] = {
                    "file": svg_path.name,
                    "section": section,
                    "chart_key": chart_key,
                    "state": chart.state,
                    "match_count": chart.match_count,
                    "svg_sha256": digest16,
                }
            manifest_path = out_dir / "manifest.json"
            manifest_path.write_text(
                json.dumps(manifest, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            return out_dir, manifest_path

        # Primary export: $WWDM_QA_ARTIFACT_DIR/task011_fixture_figures when set, else temp dir
        env_dir = os.environ.get("WWDM_QA_ARTIFACT_DIR", "").strip()
        target_root = Path(env_dir) if env_dir else (self.root / "qa_artifacts_fallback")
        out_dir, manifest_path = _export_to_dir(target_root)

        loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
        expected_stems = [f"{sec}_{key}" for sec, key in EXPECTED_FIXTURE_SVG_SPECS]
        self.assertEqual(sorted(loaded.keys()), sorted(expected_stems))

        for stem in expected_stems:
            entry = loaded[stem]
            svg_path = out_dir / f"{stem}.svg"
            self.assertTrue(svg_path.is_file(), f"Missing SVG file: {svg_path}")
            raw = svg_path.read_bytes()
            sha16 = hashlib.sha256(raw).hexdigest()[:16]
            self.assertEqual(len(entry["svg_sha256"]), 16)
            self.assertEqual(entry["svg_sha256"], sha16)
            # Confirm no raw IDs leaked into SVG
            text = raw.decode("utf-8")
            self.assertNotIn("m_secret_f011_01", text)
            self.assertNotIn("pk_secret_shared", text)

        # Explicitly verify unset-env fallback uses a temporary directory cleanly
        env_without = {k: v for k, v in os.environ.items() if k != "WWDM_QA_ARTIFACT_DIR"}
        with patch.dict(os.environ, env_without, clear=True):
            self.assertIsNone(os.environ.get("WWDM_QA_ARTIFACT_DIR"))
            fb_dir, fb_manifest = _export_to_dir(self.root / "unset_env_tmp")
            self.assertTrue(fb_manifest.is_file())
            self.assertEqual(
                len(json.loads(fb_manifest.read_text(encoding="utf-8"))),
                len(EXPECTED_FIXTURE_SVG_SPECS),
            )
            self.assertTrue(str(fb_dir).startswith(str(self.root)))

        self._evidence["qa_gap_011_01_svg_count"] = len(expected_stems)
        self._evidence["qa_gap_011_01_manifest_verified"] = True


if __name__ == "__main__":
    unittest.main()
