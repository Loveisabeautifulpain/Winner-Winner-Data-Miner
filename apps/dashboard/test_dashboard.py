"""Unit tests of the dashboard with a real PostgreSQL. Synthetic data only.

Every test creates and drops a database of its own on WWDM_PG_DSN.
"""

import dataclasses
import os
import unittest
import uuid
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest import mock

from psycopg import conninfo, errors, sql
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
from services.serving import (
    CollectorRun,
    Contribution,
    FailedMatch,
    GoldMatch,
    GoldSnapshot,
    Participant,
    Quality,
    RunResult,
    connect,
    current,
    install,
    publish_runs,
    publish_snapshot,
)

APP = Path(__file__).resolve().with_name("app.py")
VERSION = "spark_batch_v1"


def fact(metric, dimension, n, value=None, phase="1", subdimension="*"):
    return Contribution(phase, metric, dimension, n,
                        None if value is None else Decimal(value), subdimension)


def hits(weapon, n, damage, phase="1", distance="[0,10)"):
    return fact("weapon_hits", weapon, n, damage, phase, distance)


def match(match_id, *facts, day=1, **changes):
    return GoldMatch(**{
        "shard": "steam", "match_id": match_id, "revision": "a" * 64 + "." + "a" * 64,
        "contributions": (Contribution("*", "matches", "*", 1), *facts),
        "map": "A", "mode": "squad", "created_at": f"2026-12-{day:02d}T00:00:00Z",
        **changes})


class DashboardTest(unittest.TestCase):
    def setUp(self):
        admin = connect()
        self.addCleanup(admin.close)
        name = "wwdm_test_" + uuid.uuid4().hex
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        self.addCleanup(admin.execute, sql.SQL(
            "DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        self.dsn = conninfo.make_conninfo(os.environ["WWDM_PG_DSN"], dbname=name)
        self.conn = connect(self.dsn)
        self.addCleanup(self.conn.close)
        install(self.conn)

    def publish(self, *matches, failed=()):
        """Publish S1, S2 and so on, and read it back."""
        generation = current(self.conn)["generation"]
        publish_snapshot(
            self.conn, GoldSnapshot(f"S{generation + 1}", VERSION, matches, failed),
            expected_generation=generation)
        return read_snapshot(self.conn)

    def link(self, *runs, snapshot_id="S1"):
        publish_runs(self.conn, runs, snapshot_id=snapshot_id, metric_version=VERSION)
        return read_snapshot(self.conn)

    def assert_points(self, chart, wanted):
        """wanted maps label to (numerator, denominator, value)."""
        self.assertEqual(chart.state, "ok")
        self.assertEqual({
            point["label"]: (point["numerator"], point["denominator"], point["value"])
            for point in chart.points}, wanted)

    # AC1

    def test_f011_filters(self):
        data = self.publish(
            match("m1", hits("AK", 1, 10)),
            match("m1", hits("AK", 1, 20), shard="kakao", map="B", mode="solo", day=2))
        chart = history(data).charts["damage_by_distance"]
        self.assertEqual((chart.match_count, chart.state), (2, "zero_denominator"))

        def damage(**filters):
            page = history(data, Filters(weapon="AK", **filters))
            chart = page.charts["damage_by_distance"]
            return page.match_count, sum(p["numerator"] for p in chart.points)

        self.assertEqual(damage(), (2, 30))
        for filters in ({"map": "A"}, {"mode": "squad"}, {"date_to": date(2026, 12, 1)}):
            with self.subTest(filters):
                self.assertEqual(damage(**filters), (1, 10))
                self.assertEqual(overview(data, Filters(**filters)).match_count, 1)
        self.assertEqual(damage(date_from=date(2026, 12, 2)), (1, 20))
        for page in (overview(data, Filters(map="C")), history(data, Filters(map="C"))):
            self.assertEqual((page.match_count, page.removed), (0, {"map": 2}))
            self.assertEqual({chart.state for chart in page.charts.values()}, {"empty"})
            self.assertIn("map loại 2", page.charts[next(iter(page.charts))].note)

    def test_f011_players(self):
        people = Participant("p1", "k1", "1", "human")
        data = self.publish(
            match("m1", participants=(people, Participant("p2", None, "2", "bot"))),
            match("m2", participants=(people,)),
            match("m1", participants=(people,), shard="kakao", map="B"))
        page = overview(data)
        self.assertEqual((page.stats["players"].value, page.stats["players"].missing),
                         (2, 1))
        chart = page.charts["participant_kinds"]
        self.assert_points(chart, {"human": (3, 4, 0.75), "bot": (1, 4, 0.25)})
        self.assertEqual([(p["players"], p["missing_key"]) for p in chart.points],
                         [(2, 0), (0, 1)])
        self.assertEqual(
            overview(data, Filters(map="B")).stats["players"].value, 1)

    def test_overview_charts(self):
        data = self.publish(
            match("m1", source_bytes=100, quality=(
                Quality("event", "Hit", True, "bad_time=1", 4, 3, 1),
                Quality("attacker_team", "Hit", True, "no_team=2", 4, 2, 2),
                Quality("damage", "Hit", False, "no_events", 0, 0, 0))),
            match("m2", source_bytes=50, quality=(
                Quality("event", "Hit", True, None, 6, 6, 0),)),
            match("m3", map="unknown", quality=(
                Quality("event", "Other", True, None, 10, 10, 0),
                Quality("known_type", "Other", False, "unknown_type=10", 10, 0, 10))))
        page = overview(data)
        self.assertEqual(
            {key: (stat.value, stat.state, stat.missing)
             for key, stat in page.stats.items()},
            {"matches": (3, "ok", 0), "event_indices": (20, "ok", 0),
             "source_bytes": (150, "missing", 1), "players": (None, "missing", 0)})
        chart = page.charts["matches_by_map_mode"]
        self.assert_points(chart, {"A · squad": (2, 3, 2 / 3),
                                   "unknown · squad": (1, 3, 1 / 3)})
        self.assertEqual((chart.n, chart.unknown), (2, 1))
        chart = page.charts["events_by_type"]
        self.assert_points(chart, {"Hit": (10, 20, 0.5), "Other": (10, 20, 0.5)})
        self.assertEqual((chart.unknown, chart.missing_rate, chart.excluded),
                         (10, 0.5, {"bad_time": 1}))
        # m2 has hits, but none with an attacker.
        matches = {p["label"]: p for p in page.charts["feature_matches"].points}
        values = {p["label"]: p for p in page.charts["feature_values"].points}
        self.assertEqual(matches["attacker_team · Hit"]["value"], 0.5)
        self.assertEqual(values["attacker_team · Hit"]["value"], 0.2)
        self.assertIsNone(values["damage · Hit"]["value"])
        self.assertNotIn("damage · Hit", figure(page.charts["feature_values"]).data[0].y)

        only = overview(data, Filters(map="A"))
        self.assertEqual((only.stats["source_bytes"].value,
                          only.stats["source_bytes"].state), (150, "ok"))
        # An older view does not have the number of known sizes.
        old = dataclasses.replace(data, overview=tuple(
            {name: value for name, value in row.items()
             if name != "source_bytes_count"} for row in data.overview))
        stat = overview(old, Filters(map="A")).stats["source_bytes"]
        self.assertEqual((stat.state, stat.missing), ("missing", None))

    def test_runs(self):  # CR-011-02
        data = self.publish(match("m1"), match("m2", map="B"))
        chart = overview(data).charts["run_complete"]
        self.assertEqual((chart.state, chart.points), ("missing", ()))
        self.assertIn("run_results_missing", chart.note)
        done = [RunResult("steam", name, "complete") for name in ("m1", "m2", "m9")]
        runs = (CollectorRun("r1", tuple(done)), CollectorRun("r2", (
            done[0], RunResult("steam", "m2", "skipped"))), CollectorRun("r3"))
        self.link(*runs)
        data = self.link(*runs)

        def counts(**filters):
            page = overview(data, Filters(**filters))
            return page.match_count, {
                p["label"]: p["value"] for p in page.charts["run_complete"].points}

        self.assertEqual(counts(), (2, {"r1": 2, "r2": 1, "r3": 0}))
        self.assertEqual(counts(map="B"), (1, {"r1": 1, "r2": 0, "r3": 0}))
        self.assertIn("1 cặp", overview(data).charts["run_complete"].note)
        self.assertEqual(list(figure(overview(data).charts["run_complete"]).data[0].y),
                         [2, 1, 0])
        data = self.publish(match("m1"))
        self.assertEqual(overview(data).charts["run_complete"].state, "missing")

    def test_history_charts(self):
        data = self.publish(
            match("m1", hits("AK", 3, 30), hits("M24", 1, 50, distance="[100,200)"),
                  hits("unknown", 1, 5, distance="unknown"),
                  fact("weapon_kills", "M24", 1),
                  fact("combat_hits", "eligible", 5, 85),
                  fact("combat_hits", "excluded", 2, 4),
                  fact("combat_hits", "missing", 1),
                  fact("damage_histogram", "[100,inf)", 1, 50),
                  fact("damage_histogram", "[10,20)", 4, 35),
                  fact("damage_by_distance", "[0,10)", 3, 30),
                  fact("damage_by_distance", "[100,200)", 1, 50),
                  fact("damage_by_distance", "unknown", 1, 5),
                  fact("combat_density", "observed", 4, 120),
                  fact("combat_density", "observed", 0, 60, phase="2"),
                  fact("combat_density", "unknown", 1),
                  fact("hits_by_kind", "human", 3, 30),
                  fact("hits_by_kind", "bot", 1, 50),
                  fact("hits_by_kind", "unknown", 1, 5),
                  fact("survival", "[0,60)", 1, 30, phase="*"),
                  fact("survival", "unknown", 1, phase="*"),
                  fact("kill_location", "2:3", 1), fact("death_location", "4:3", 2),
                  participants=(Participant("p1", "k1", "1", "human", 60.0),
                                Participant("p2", "k2", "2", "bot", 30.0))),
            match("m2", roster_valid=False))
        page = history(data)
        self.assertEqual((page.match_count, page.excluded), (2, {"roster_invalid": 1}))
        charts = page.charts
        self.assert_points(charts["weapon_hits"],
                           {"AK": (3, 4, 0.75), "M24": (1, 4, 0.25)})
        self.assertEqual(
            (charts["weapon_hits"].n, charts["weapon_hits"].unknown,
             charts["weapon_hits"].missing_rate, charts["weapon_hits"].excluded),
            (4, 1, 0.2, {"excluded": 2, "missing": 1}))
        self.assert_points(charts["weapon_kills"], {"M24": (1, 1, 1)})
        self.assertEqual([(p["label"], p["value"], p["share"])
                          for p in charts["damage_histogram"].points],
                         [("[10,20)", 4, 0.8), ("[100,inf)", 1, 0.2)])
        self.assert_points(charts["damage_by_distance"],
                           {"[0,10)": (30, 3, 10), "[100,200)": (50, 1, 50)})
        self.assertEqual(charts["damage_by_distance"].unknown, 1)
        self.assertEqual(
            [(p["label"], p["group"], p["numerator"], p["denominator"], p["value"],
              p["match_count"], p["bot_share"])
             for p in charts["combat_density"].points],
            [("1", "A · squad", 4, 2, 2, 1, 0.25), ("2", "A · squad", 0, 1, 0, 1, None)])
        self.assert_points(charts["hit_kinds"],
                           {"human": (3, 4, 0.75), "bot": (1, 4, 0.25)})
        self.assertEqual((charts["survival"].n, charts["survival"].unknown), (1, 1))
        heat = figure(charts["kill_location"]).data[0]
        self.assertEqual((list(heat.x), list(heat.y)), ([2], [3]))
        self.assertEqual(charts["death_location"].points[0]["value"], 2)

        bots = history(data, Filters(kind="bot"))
        self.assertEqual(bots.match_count, 1)
        self.assertEqual([(p["label"], p["value"])
                          for p in bots.charts["survival"].points], [("[0,60)", 1)])
        self.assert_points(bots.charts["hit_kinds"], {"bot": (1, 4, 0.25)})
        self.assertEqual(bots.charts["weapon_hits"].state, "unsupported_filter")

    def test_unknown_and_n_use_the_filtered_matches(self):  # CR-011-04
        data = self.publish(
            match("m1", hits("M24", 1, 50)),
            match("m2", hits("AK", 1, 10, phase="2"), hits("unknown", 1, 5)))
        chart = history(data).charts["weapon_hits"]
        self.assertEqual((chart.match_count, chart.n, chart.unknown), (2, 2, 1))
        chart = history(data, Filters(weapon="M24")).charts["weapon_hits"]
        self.assertEqual((chart.match_count, chart.n, chart.unknown,
                          chart.missing_rate), (1, 1, 0, 0))
        self.assert_points(chart, {"M24": (1, 1, 1)})
        for phase, wanted in {"1": (2, 1, 1), "2": (1, 1, 0)}.items():
            chart = history(data, Filters(phase=phase)).charts["weapon_hits"]
            self.assertEqual((chart.match_count, chart.n, chart.unknown), wanted)
        page = history(data, Filters(phase="2", weapon="M24"))
        self.assertEqual((page.match_count, page.removed),
                         (0, {"phase": 1, "weapon": 1}))

    # AC2

    def test_states_without_a_figure(self):
        rule = tuple(Contribution("*", metric, "*", None, status="unavailable",
                                  reason="rule_not_run")
                     for metric in ("first_hit_distance", "third_party"))
        data = self.publish(match(
            "m1", hits("unknown", 1, 5), fact("kill_location", "unknown", 2),
            fact("damage_by_distance", "unknown", 1, 5), *rule))
        charts = history(data).charts
        self.assertEqual({key: chart.state for key, chart in charts.items()}, {
            "weapon_hits": "zero_denominator", "weapon_kills": "zero_denominator",
            "damage_histogram": "zero_denominator",
            "damage_by_distance": "missing_coordinates",
            "first_hit_distance": "rule_not_run", "combat_density": "zero_denominator",
            "hit_kinds": "zero_denominator", "survival": "zero_denominator",
            "kill_location": "missing_coordinates",
            "death_location": "zero_denominator", "third_party": "rule_not_run"})
        for chart in charts.values():
            self.assertIsNone(figure(chart))
            self.assertEqual(chart.points, ())
        self.assertEqual((charts["weapon_hits"].missing_rate,
                          charts["weapon_kills"].missing_rate), (1, None))
        charts = history(data, Filters(phase="1")).charts
        self.assertEqual(charts["survival"].state, "unsupported_filter")

        states = {key: chart.state for key, chart in overview(data).charts.items()}
        self.assertEqual(states, {
            "run_complete": "missing", "matches_by_map_mode": "ok",
            "events_by_type": "missing", "participant_kinds": "zero_denominator",
            "feature_matches": "missing", "feature_values": "missing"})

    def test_no_snapshot(self):
        data = read_snapshot(self.conn)
        for page, charts in ((overview(data), OVERVIEW_CHARTS),
                             (history(data), HISTORY_CHARTS)):
            self.assertEqual(list(page.charts), list(charts))
            self.assertEqual({chart.state for chart in page.charts.values()}, {"empty"})

    def test_empty_cells_are_gaps(self):
        data = self.publish(
            match("m1", fact("kill_location", "0:0", 1), fact("kill_location", "2:1", 3)),
            match("m2", fact("kill_location", "5:5", 1), map="B"))
        first, second = figure(history(data).charts["kill_location"]).data
        self.assertEqual([list(line) for line in first.z],
                         [[1, None, None], [None, None, 3]])
        self.assertEqual((first.name, second.name), ("A", "B"))

    # AC3 and AC4

    def test_reader_role_is_enough(self):
        self.publish(match("m1"))
        self.conn.execute("SET ROLE wwdm_reader")
        self.assertEqual(overview(read_snapshot(self.conn)).match_count, 1)
        with self.assertRaises(errors.InsufficientPrivilege):
            self.conn.execute("SELECT * FROM serving.participants")

    def test_options(self):
        data = self.publish(match("m1", hits("M24", 1, 5, phase="10"),
                                  hits("unknown", 1, 5, phase="9")))
        found = options(data)
        self.assertEqual((found["map"], found["weapon"], found["phase"]),
                         (["A"], ["M24"], ["9", "10"]))

    def test_no_source_id_leaves_a_page(self):
        data = self.publish(
            match("SECRET-m1", hits("AK", 1, 5), fact("kill_location", "1:1", 1),
                  participants=(Participant("SECRET-p", "SECRET-k", "1"),)),
            failed=(FailedMatch("steam", "SECRET-m2", "match", "invalid_json"),))
        data = self.link(CollectorRun("r1", (
            RunResult("steam", "SECRET-m1", "complete"),)))
        shown = repr(data)
        for page in (overview(data), history(data)):
            self.assertEqual(page.provenance["failed"], {"match: invalid_json": 1})
            shown += repr(page) + "".join(
                figure(chart).to_json() for chart in page.charts.values()
                if chart.state == "ok")
        self.assertNotIn("SECRET", shown)

    def test_app_follows_the_filter_and_the_snapshot(self):
        self.publish(match("SECRET-m1", hits("AK", 1, 5)), match("m2", map="B"))
        with mock.patch.dict(os.environ, {"WWDM_PG_DSN": self.dsn}):
            app = AppTest.from_file(str(APP), default_timeout=60).run()

            def shown():
                self.assertEqual([item.value for item in app.exception], [])
                text = "\n".join(item.value for item in app.text)
                self.assertNotIn("SECRET", text)
                return app.metric[0].value, text

            matches, text = shown()
            self.assertEqual(matches, "2")
            self.assertIn("Snapshot S1 ", text)
            app.selectbox(key="map").set_value("B").run()
            matches, text = shown()
            self.assertEqual(matches, "1")
            self.assertEqual(text.count("N = 1 trận distinct"), 2)

            self.publish(*(match(name, map="B") for name in ("m2", "m3", "m4")))
            app.run()
            matches, text = shown()
            self.assertIn("Snapshot S2 ", text)
            self.assertNotIn("Snapshot S1 ", text)
            self.assertEqual(matches, "3")
            self.assertEqual(text.count("N = 3 trận distinct"), 2)

    def run_app(self):
        app = AppTest.from_file(str(APP), default_timeout=60).run()
        self.assertEqual([item.value for item in app.exception], [])
        return app

    def tab_texts(self, app):
        self.assertEqual([item.value for item in app.exception], [])
        self.assertEqual([tab.label for tab in app.tabs], ["Tổng quan", "Lịch sử"])
        return ["\n".join(item.value for item in tab.text) for tab in app.tabs]

    def test_app_provenance_follows_each_tab(self):  # CR-011-05
        self.publish(match("m1", hits("M24", 1, 50), day=1),
                     match("m2", hits("AK", 1, 10), day=2))
        with mock.patch.dict(os.environ, {"WWDM_PG_DSN": self.dsn}):
            app = self.run_app()

            def check(text, n, newest):
                self.assertIn("Snapshot S1 ", text)
                self.assertIn(f"N = {n} trận distinct", text)
                self.assertIn(f"trận mới nhất sau lọc {newest}", text)
                self.assertIn(f"Trận theo nguồn: steam {n}\n", text)

            for text in self.tab_texts(app):
                check(text, 2, "2026-12-02")
            app.selectbox(key="weapon").set_value("M24").run()
            first, second = self.tab_texts(app)
            check(first, 2, "2026-12-02")
            check(second, 1, "2026-12-01")
            self.assertNotIn("2026-12-02", second.split("sau lọc ")[1])

    def test_feature_quality(self):  # CR-011-06
        data = self.publish(match("m1", quality=(
            Quality("attacker_team", "Hit", True, "no_team=2", 4, 2, 2),
            Quality("damage", "Hit", False, "no_events", 0, 0, 0))))

        def quality(data, key):
            return {p["label"]: (p["numerator"], p["denominator"], p["value"],
                                 p["missing"], p["missing_rate"], p["reasons"])
                    for p in overview(data).charts[key].points}

        self.assertEqual(quality(data, "feature_values"), {
            "attacker_team · Hit": (2, 4, 0.5, 2, 0.5, "no_team=2"),
            "damage · Hit": (0, 0, None, 0, None, "")})
        self.assertEqual(quality(data, "feature_matches"), {
            "attacker_team · Hit": (1, 1, 1, 0, 0, ""),
            "damage · Hit": (0, 1, 0, 1, 1, "no_events=1")})
        with mock.patch.dict(os.environ, {"WWDM_PG_DSN": self.dsn}):
            text = self.tab_texts(self.run_app())[0]
        self.assertIn("attacker_team · Hit: đủ điều kiện 2/4 · thiếu 2/4 (50.0%) · "
                      "loại: no_team=2", text)
        self.assertIn("damage · Hit: đủ điều kiện 0/0 · thiếu 0/0 (thiếu dữ liệu) · "
                      "loại: không", text)

        # m2 has hits, but none with an attacker. Reasons add up over matches.
        data = self.publish(
            match("m3", quality=(
                Quality("event", "Hit", True, None, 4, 4, 0),
                Quality("attacker_team", "Hit", True, "no_attacker=1;no_team=1",
                        4, 2, 2))),
            match("m2", quality=(Quality("event", "Hit", True, None, 6, 6, 0),)))
        self.assertEqual(quality(data, "feature_values")["attacker_team · Hit"],
                         (2, 10, 0.2, 8, 0.8, "no_attacker=7; no_team=1"))
        self.assertEqual(quality(data, "feature_matches")["attacker_team · Hit"],
                         (1, 2, 0.5, 1, 0.5, "no_attacker=1"))

    def test_app_hides_the_address_on_failure(self):
        with mock.patch.dict(os.environ, {
                "WWDM_PG_DSN": "postgresql://SECRET@127.0.0.1:1/none"}):
            app = AppTest.from_file(str(APP), default_timeout=60).run()
        self.assertEqual([item.value for item in app.exception], [])
        self.assertEqual([item.value for item in app.error],
                         ["Không đọc được PostgreSQL: OperationalError"])


if __name__ == "__main__":
    unittest.main()
