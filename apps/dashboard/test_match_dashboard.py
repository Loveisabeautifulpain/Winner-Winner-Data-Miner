"""Unit tests of TASK-012 with a real PostgreSQL and the real ledger.

Synthetic data only. Every test creates and drops a database of its own on
WWDM_PG_DSN. Expected values are worked out by hand from the fixtures below.
"""

import os
import tempfile
import unittest
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest import mock

import psycopg
from psycopg import conninfo, sql
from streamlit.testing.v1 import AppTest

from apps.dashboard import live, match_pages, tournament
from apps.dashboard.database import failure_code, open_reader
from apps.dashboard.tournament import Filters
from pipelines.normalize.test_normalize import (
    A,
    B,
    event,
    hit,
    match_document,
    person,
)
from pipelines.stream import SIMULATION, Ledger
from pipelines.stream.test_stream import Match
from services.serving import (
    Contribution,
    GoldMatch,
    Participant,
    ServingError,
    Team,
    connect,
    current,
    install,
    publish_snapshot,
    read_ledger,
    write_sessions,
)
from services.serving.test_serving import MATCHES, gold, past, revision, snapshot

APP = Path(__file__).resolve().with_name("match_app.py")
SIM = "00000000-0000-4000-8000-00000000000"
KEYS = {number: (SIM + number, "steam", "m9") for number in "123"}
TIMEOUT_S = 60


def f012():
    """Two teams of one player. A hits B at second 30 and kills B at second 70."""
    return [event("LogMatchStart", 0), event("LogPhaseChange", 10, phase=1),
            hit(30, A, B, 0),
            event("LogPlayerKillV2", 70, killer=person(A), victim=person(B)),
            event("LogMatchEnd", 90)]


def cup(match_id, tournament_id, *rows, **changes):
    """A match of a tournament. rows are (metric, dimension, n[, value])."""
    return GoldMatch(**{
        "shard": "tournament", "match_id": match_id, "revision": revision("a"),
        "contributions": (MATCHES, *(
            Contribution("1", metric, dimension, n, *map(Decimal, value),
                         subdimension="[0,10)" if "weapon" in metric else "*")
            for metric, dimension, n, *value in rows)),
        "source_type": "tournament", "tournament_id": tournament_id,
        "map": "Example", "mode": "squad-fpp",
        "created_at": "2026-12-01T00:00:00Z", **changes})


def cups(linked=True):
    """cup1 has m1, m2 and m3 without a valid roster. cup2 has m4."""
    first, second = ("cup1", "cup2") if linked else (None, None)
    one = Participant("p1", "k1", "1")
    return (
        cup("m1", first, ("team_damage", "1", 2, 30), ("team_damage", "2", 1, 10),
            ("team_kills", "1", 2), ("player_damage", "k1", 2, 30),
            ("player_damage", "k2", 1, 10), ("player_kills", "k1", 2),
            ("weapon_hits", "AK", 2, 30), ("weapon_hits", "M4", 1, 10),
            ("weapon_kills", "AK", 1), ("weapon_kills", "unknown", 1),
            teams=(Team("1", 1), Team("2")),
            participants=(one, Participant("p2", "k2", "2"),
                          Participant("p3", None, "2"))),
        cup("m2", first, teams=(Team("7", 1),), created_at="2026-12-03T00:00:00Z",
            participants=(Participant("p1", "k1", "7"),)),
        cup("m3", first, roster_valid=False, created_at=None, participants=(one,)),
        cup("m4", second, ("team_damage", "1", 1, 26), ("team_kills", "1", 1),
            ("weapon_hits", "AK", 1, 26), ("weapon_kills", "AK", 1),
            teams=(Team("1", 1),)))


class PureTest(unittest.TestCase):
    def test_missing_values_do_not_look_like_zero(self):
        self.assertEqual(
            [match_pages.show(value) for value in (
                None, 0, Decimal(0), Decimal("2.50"), Decimal(100), True)],
            ["thiếu dữ liệu", "0", "0", "2.5", "100", "có"])
        self.assertEqual([match_pages.show_clock(value) for value in (
            None, 0, Decimal("70.9"))], ["thiếu dữ liệu", "0:00", "1:10"])

    def test_figures_leave_out_missing_values(self):
        rows = [{"phase": "1", "window_start_s": start, "hits": hits}
                for start, hits in ((0, 2), (60, None), (120, 0))]
        trace, = match_pages.window_figure(rows, "hits").data
        self.assertEqual((list(trace.x), list(trace.y)), ([0, 120], [2, 0]))
        rows = [{"tournament_id": "c", "weapon_id": name, "kill_share": share}
                for name, share in (("AK", Decimal("0.5")), ("unknown", None))]
        trace, = match_pages.weapon_figure(rows).data
        self.assertEqual((list(trace.x), list(trace.y)), (["AK"], [0.5]))

    def test_every_simulation_is_labelled(self):  # AC2
        for source, tournament_id, text in (
                ("steam", None, "Steam"), ("tournament", "cup1", "cup1"),
                ("unknown", None, "chưa xác minh")):
            label = live.source_label({"source_type": source,
                                       "tournament_id": tournament_id})
            self.assertTrue(label.startswith("MÔ PHỎNG"))
            self.assertIn(text, label)

    def test_failure_codes(self):
        self.assertEqual([failure_code(error) for error in (
            psycopg.OperationalError(), psycopg.errors.UndefinedTable(),
            ServingError())], ["disconnected", "query_failed", "not_configured"])

    def test_filters_that_have_no_meaning(self):
        with self.assertRaises(ValueError):
            Filters(team_id="1")


class DatabaseTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        admin = connect()
        self.addCleanup(admin.close)
        name = "wwdm_test_" + uuid.uuid4().hex
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        self.addCleanup(admin.execute, sql.SQL(
            "DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        dsn = conninfo.make_conninfo(os.environ["WWDM_PG_DSN"], dbname=name)
        self.conn = connect(dsn)
        self.addCleanup(self.conn.close)
        install(self.conn)
        # From here on the dashboard reads this database.
        environment = mock.patch.dict(os.environ, {"WWDM_PG_DSN": dsn})
        environment.start()
        self.addCleanup(environment.stop)

    def publish(self, *matches):
        generation = current(self.conn)["generation"]
        publish_snapshot(self.conn, snapshot(f"S{generation + 1}", *matches),
                         expected_generation=generation)

    def publish_history(self):
        """F012: damage 5 before the match and 50 after it, and the match itself."""
        day = {"start_at": "2026-11-30T00:00:00Z", "end_at": "2026-11-30T00:01:30Z"}
        self.publish(past("before", 1, 5, **day), past("after", 3, 50),
                     past("m9", 1, 100, **day))

    def play(self, number, *indices, controls=False, minimum=1):
        """Send events of F012 to the ledger of a session and store its state."""
        match = Match(self.root, "m9", f012(), SIM + number,
                      match_document("m9", teams=(A, B)))
        path = self.root / number / "ledger.db"
        with Ledger(path, SIMULATION, data_root=self.root / "data",
                    manifest_dir=self.root / "manifests") as ledger:
            ledger.process(match.events(*indices)
                           + (match.controls() if controls else []))
        write_sessions(self.conn, read_ledger(
            path, SIMULATION, playback_speeds={SIM + number: 5}),
            baseline_min_matches=minimum)

    def tournaments(self):
        conn = open_reader()
        try:
            return tournament.load_tournaments(conn)
        finally:
            conn.close()

    # AC1

    def test_matches_and_results(self):
        self.publish(*cups(), gold("s1", 9))
        data = self.tournaments()
        self.assertEqual(
            [(row["tournament_id"], row["match_id"], row["team_count"],
              row["missing"]) for row in tournament.list_matches(data).rows],
            [("cup1", "m1", 2, ("rank",)), ("cup1", "m2", 1, ()),
             ("cup1", "m3", 0, ("match_date", "roster", "rank")),
             ("cup2", "m4", 1, ())])
        self.assertEqual(
            [(row["match_id"], row["team_id"], row["rank"], row["kills"],
              row["damage"]) for row in tournament.list_teams(data).rows],
            [("m1", "1", 1, 2, 30), ("m1", "2", None, 0, 10), ("m2", "7", 1, 0, 0),
             ("m4", "1", 1, 1, 26)])

    def test_players_and_weapons(self):
        self.publish(*cups())
        data = self.tournaments()
        names = ("player", "match_count", "eligible_count", "missing_count", "kills",
                 "damage", "kills_per_match", "damage_per_match")
        first, second = (tournament.player_alias("tournament", key)
                         for key in ("k1", "k2"))
        self.assertEqual(
            [tuple(row[name] for name in names)
             for row in tournament.list_players(data).rows],
            [(first, 3, 2, 1, 2, 30, 1, 15), (second, 1, 1, 0, 0, 10, 0, 10)])
        self.assertEqual(tournament.missing_players(data), 1)
        only, = tournament.list_players(
            data, Filters(match=("tournament", "m3"))).rows
        self.assertEqual((only["eligible_count"], only["kills"],
                          only["kills_per_match"]), (0, None, None))

        rows = tournament.list_weapons(data, Filters("cup1")).rows
        self.assertEqual(
            [(row["weapon_id"], row["hits"], row["kills"], row["damage"],
              row["hit_share"], row["kill_share"]) for row in rows],
            [("AK", 2, 1, 30, Decimal(2) / 3, 1), ("M4", 1, 0, 10, Decimal(1) / 3, 0),
             ("unknown", 0, 1, 0, None, None)])

    def test_filters(self):
        self.publish(*cups())
        data = self.tournaments()

        def found(**filters):
            return [row["match_id"] for row in tournament.list_matches(
                data, Filters(**filters)).rows]

        self.assertEqual(found(tournament_id="cup2"), ["m4"])
        self.assertEqual(found(date_from=date(2026, 12, 2)), ["m2"])
        self.assertEqual(found(date_to=date(2026, 12, 1)), ["m1", "m4"])
        self.assertEqual(tournament.list_matches(data, Filters(map="Other")).reason,
                         "no_match")
        team = Filters(match=("tournament", "m1"), team_id="2")
        self.assertEqual([row["damage"] for row in
                          tournament.list_teams(data, team).rows], [10])
        self.assertEqual([row["damage"] for row in
                          tournament.list_players(data, team).rows], [10])
        self.assertEqual(tournament.list_weapons(data, team),
                         tournament.Section(reason="weapon_without_team"))

    def test_comparison_needs_the_same_map_and_mode(self):
        self.publish(*cups(), cup("m5", "cup2", map="Other"),
                     cup("m6", "cup1", map="unknown"))
        rows = tournament.compare_tournaments(
            self.tournaments(), "cup1", "cup2").rows
        self.assertEqual(
            [tuple(row[name] for name in (
                "map", "metric", "weapon_id", "left", "left_n", "right", "right_n",
                "difference", "reason")) for row in rows],
            [("Example", "kills_per_match", None, 1, 2, 1, 1, 0, None),
             ("Example", "damage_per_match", None, 20, 2, 26, 1, -6, None),
             ("Example", "kill_share", "AK", 1, 2, 1, 1, 0, None),
             ("Example", "kill_share", "M4", 0, 2, 0, 1, 0, None),
             ("Other", "kills_per_match", None, None, 0, 0, 1, None,
              "missing_sample"),
             ("Other", "damage_per_match", None, None, 0, 0, 1, None,
              "missing_sample"),
             ("unknown", "kills_per_match", None, 0, 1, None, 0, None,
              "cohort_unknown"),
             ("unknown", "damage_per_match", None, 0, 1, None, 0, None,
              "cohort_unknown")])

    def test_coverage(self):  # CR-012-02
        self.publish(*cups(), cup("m5", "cup2", map="Other"))
        data = self.tournaments()
        names = ("match_count", "eligible_count", "roster_invalid_count",
                 "roster_missing_rate", "hits", "unknown_hits", "hits_missing_rate",
                 "kills", "unknown_kills", "kills_missing_rate")

        def numbers(row):
            return tuple(row[name] for name in names)

        first = (3, 2, 1, Decimal(1) / 3, 3, 0, 0, 2, 1, Decimal("0.5"))
        nothing = (0, 0, 0, None, None, None, None, None, None, None)
        self.assertEqual(numbers(tournament.coverage(data, Filters("cup1"))), first)
        self.assertEqual(numbers(tournament.coverage(
            data, Filters(match=("tournament", "m3")))),
            (1, 0, 1, 1, None, None, None, None, None, None))
        self.assertEqual(numbers(tournament.coverage(data, Filters(map="None"))),
                         nothing)
        self.assertEqual(
            [(row["map"], row["tournament_id"], numbers(row)) for row in
             tournament.compare_coverage(data, "cup1", "cup2").rows],
            [("Example", "cup1", first),
             ("Example", "cup2", (1, 1, 0, 0, 1, 0, 0, 1, 0, 0)),
             ("Other", "cup1", nothing),
             ("Other", "cup2", (1, 1, 0, 0, 0, 0, None, 0, 0, None))])

    # AC2

    def test_lost_link_is_unsupported(self):
        self.assertEqual(self.tournaments().reason, "no_snapshot")
        self.publish(*cups())
        self.assertIsNone(self.tournaments().reason)
        self.publish(*cups(linked=False), gold("s1", 9))
        data = self.tournaments()
        self.assertEqual((data.reason, data.unlinked_count), ("no_verified_link", 4))
        for rows in (tournament.list_matches, tournament.list_teams,
                     tournament.list_players, tournament.list_weapons):
            self.assertEqual(rows(data),
                             tournament.Section(reason="no_verified_link"))
        self.assertEqual(
            [(row["source"], row["status"], row["match_count"])
             for row in tournament.source_status(data)],
            [("tournament", "unsupported", 0), ("steam", "available", 1),
             ("ranked", "unsupported", None)])

    # AC3

    def test_f012_at_every_mark(self):
        self.publish_history()
        poller = live.Poller()
        self.assertEqual(poller.poll().sessions, ())

        # indices, controls: clock, alive, teams, kills, damage, window, feed, board
        marks = (
            ((0, 1), False, (10, 2, 2, 0, 0, 10, 0), [],
             [(1, "1", 0, 0), (1, "2", 0, 0)], [(0, "1", 0, 0)]),
            ((2,), False, (30, 2, 2, 0, 10, 30, 1), [],
             [(1, "1", 0, 10), (2, "2", 0, 0)], [(0, "1", 1, 0)]),
            ((3,), False, (70, 1, 1, 1, 10, 10, 0), [(70, 3, "1", "2")],
             [(1, "1", 1, 10), (2, "2", 0, 0)], [(0, "1", 1, 0), (1, "1", 0, 1)]),
            ((4,), True, (90, 1, 1, 1, 10, 30, 0), [(70, 3, "1", "2")],
             [(1, "1", 1, 10), (2, "2", 0, 0)], [(0, "1", 1, 0), (1, "1", 0, 1)]))
        for indices, controls, numbers, feed, board, windows in marks:
            with self.subTest(clock=numbers[0]):
                self.play("1", *indices, controls=controls)
                poll = poller.poll(KEYS["1"])
                detail = poll.detail
                self.assertFalse(poll.stale)
                self.assertEqual(tuple(detail.session[name] for name in (
                    "elapsed_s", "alive", "alive_teams", "kills", "damage",
                    "window_s", "window_hits")), numbers)
                self.assertEqual(detail.session["status"],
                                 "complete" if controls else "open")
                self.assertEqual([(row["elapsed_s"], row["event_index"],
                                   row["killer_team"], row["victim_team"])
                                  for row in detail.feed], feed)
                self.assertEqual([(row["place"], row["team_id"], row["kills"],
                                   row["damage"]) for row in detail.teams], board)
                self.assertEqual(
                    [(row["window_index"], row["phase"], row["hits"], row["kills"])
                     for row in live.view_session(detail, phase="1").windows],
                    windows)
        self.assertEqual(live.phases_of(detail), ["1", "unknown"])
        loser = live.view_session(detail, team_id="2")
        self.assertEqual(([row["place"] for row in loser.teams], len(loser.feed)),
                         ([2], 1))
        self.assertEqual(live.view_session(detail, phase="unknown").feed, ())

    def test_sessions_do_not_mix_and_a_lost_connection_is_stale(self):
        self.play("1", 0, 1, 2, 3)
        self.play("2", 0, 1, 2)
        times = [datetime(2026, 12, 29, 0, 0, second, tzinfo=timezone.utc)
                 for second in range(3)]
        broken = []

        def open_connection():
            if broken:
                raise psycopg.OperationalError("secret host")
            return open_reader()

        poller = live.Poller(open_connection, iter(times).__next__)
        first, second = poller.poll(KEYS["1"]), poller.poll(KEYS["2"])
        self.assertEqual([len(poll.sessions) for poll in (first, second)], [2, 2])
        for poll, number, kills in ((first, "1", 1), (second, "2", 0)):
            rows = (poll.detail.session, *poll.detail.teams, *poll.detail.feed,
                    *poll.detail.windows)
            self.assertEqual({live.session_key(row) for row in rows}, {KEYS[number]})
            self.assertEqual((poll.detail.session["kills"], len(poll.detail.feed)),
                             (kills, kills))

        broken.append(True)
        lost = poller.poll(KEYS["1"])
        self.assertEqual((lost.stale, lost.error, lost.read_at, lost.detail),
                         (True, "disconnected", times[0], first.detail))
        never = poller.poll(KEYS["3"])  # not the state of another session
        self.assertEqual((never.stale, never.detail), (True, None))

        broken.clear()
        self.play("1", 4)
        back = poller.poll(KEYS["1"])
        self.assertEqual((back.stale, back.read_at, back.detail.session["elapsed_s"]),
                         (False, times[2], 90))

    # AC4

    def test_f012_baseline(self):
        self.publish_history()
        self.play("1", 0, 1, 2)
        self.play("2", 0, 1, 2, minimum=2)
        details = {number: live.load_live(self.conn, KEYS[number])[1]
                   for number in "12"}

        def compared(number, metric="damage", **filters):
            row = next(row for row in live.compare(details[number], **filters)
                       if row["metric"] == metric)
            return tuple(row[name] for name in (
                "current", "baseline", "difference", "n", "reason"))

        self.assertEqual(compared("1"), (10, 5, 5, 1, None))
        self.assertEqual(compared("1", "window_hits_per_minute"), (2, 2, 0, 1, None))
        self.assertEqual(compared("2"), (10, None, None, 1, "insufficient_sample"))
        self.assertEqual(compared("1", team_id="1"),
                         (10, None, None, 0, "identity_unverified"))
        self.assertEqual(compared("1", phase="1"), compared("1"))
        self.assertEqual(compared("1", phase="unknown"),
                         (10, None, None, 1, "phase_not_current"))

    # Pages

    def app(self, area):
        app = AppTest.from_file(str(APP), default_timeout=TIMEOUT_S).run()
        if area != app.radio(key="match_area").value:
            app.radio(key="match_area").set_value(area).run()
        self.assertFalse(app.exception)
        return app

    def text(self, app):
        """Everything that the page shows outside its charts."""
        self.assertFalse(app.exception)
        parts = [item.value for kind in ("text", "info", "warning", "error", "caption")
                 for item in getattr(app, kind)]
        parts += [frame.value.to_csv() for frame in app.dataframe]
        return "\n".join(parts)

    def test_tournament_page(self):
        self.publish(*cups())
        app = self.app("Giải đấu")
        text = self.text(app)
        self.assertIn("N = 4 trận · đủ điều kiện 3 · loại vì roster 1", text)
        self.assertIn(tournament.player_alias("tournament", "k1"), text)
        for hidden in ("k1", "k2"):
            self.assertNotRegex(text, rf"\b{hidden}\b")
        app.selectbox(key="tournament_id").set_value("cup2").run()
        self.assertIn("N = 1 trận", self.text(app))

        self.publish(*cups(linked=False))
        app.run()
        self.assertIn("unsupported", self.text(app))
        self.assertNotIn("cup1", self.text(app))

    def test_weapon_chart_never_mixes_tournaments(self):  # CR-012-01
        kill = ("weapon_kills", "AK", 1)
        for changes in ({"map": "Other"}, {"mode": "solo"}):
            with self.subTest(**changes):
                self.publish(cup("m1", "cup1", kill),
                             cup("m2", "cup2", kill, **changes))
                app = self.app("Giải đấu")
                self.assertEqual(len(app.get("plotly_chart")), 0)
                self.assertIn("Chọn một giải để xem biểu đồ", self.text(app))
                app.selectbox(key="tournament_id").set_value("cup1").run()
                self.assertNotIn("Chọn một giải để xem biểu đồ", self.text(app))
                self.assertEqual(len(app.get("plotly_chart")), 1)

    def test_page_shows_coverage(self):  # CR-012-02
        self.publish(*cups())
        app = self.app("Giải đấu")
        app.selectbox(key="tournament_id").set_value("cup1").run()
        text = self.text(app)
        self.assertIn("N = 3 trận · đủ điều kiện 2 · loại vì roster 1 · "
                      "tỷ lệ thiếu roster 1/3 = 0.333", text)
        self.assertIn("Kill của trận đủ điều kiện: 2 · unknown 1 · "
                      "tỷ lệ thiếu vũ khí 1/2 = 0.5", text)

        app.selectbox(key="tournament_id").set_value(match_pages.ALL).run()
        self.assertFalse(app.exception)
        table, = (frame.value for frame in app.dataframe
                  if "Tỷ lệ thiếu roster" in frame.value.columns)
        self.assertEqual(
            table[["Giải", "N trận", "Đủ điều kiện", "Loại vì roster",
                   "Tỷ lệ thiếu roster", "Kill", "Kill unknown",
                   "Tỷ lệ kill thiếu vũ khí"]].values.tolist(),
            [["cup1", "3", "2", "1", "0.333", "2", "1", "0.5"],
             ["cup2", "1", "1", "0", "0", "1", "0", "0"]])

        app.selectbox(key="tournament_match").set_value(("tournament", "m3")).run()
        self.assertIn("Kill của trận đủ điều kiện: thiếu dữ liệu · "
                      "unknown thiếu dữ liệu · tỷ lệ thiếu vũ khí thiếu dữ liệu",
                      self.text(app))

    def test_live_page(self):
        self.assertIn("chờ event", self.text(self.app("Trận mô phỏng")))
        self.publish_history()
        self.play("1", 0, 1, 2)
        app = self.app("Trận mô phỏng")
        self.assertIn("phát lại trận Steam", self.text(app))

        def metrics():
            self.assertFalse(app.exception)
            return {item.label: item.value for item in app.metric}

        self.assertEqual((metrics()["Clock"], metrics()["Đội còn sống"]),
                         ("0:30", "2"))
        self.play("2", 0, 1, 2, 3)
        app.run()
        app.selectbox(key="live_simulation").set_value(SIM + "2").run()
        self.assertEqual((metrics()["Clock"], metrics()["Đội còn sống"]),
                         ("1:10", "1"))
        self.play("0", 0, 1)  # sorts first, and the choice stays
        app.run()
        self.assertEqual(metrics()["Clock"], "1:10")

        lost = conninfo.make_conninfo(os.environ["WWDM_PG_DSN"], port=1)
        with mock.patch.dict(os.environ, {"WWDM_PG_DSN": lost}):
            app.run()
            self.assertIn("stale", self.text(app))
            self.assertEqual(metrics()["Clock"], "1:10")
        app.run()
        self.assertNotIn("stale", self.text(app))


if __name__ == "__main__":
    unittest.main()
