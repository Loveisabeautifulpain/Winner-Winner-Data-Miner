"""Unit tests of the serving layer with a real PostgreSQL. Synthetic data only.

Every database test creates and drops a database of its own on WWDM_PG_DSN.
"""

import dataclasses
import hashlib
import json
import os
import tempfile
import unittest
import uuid
from decimal import Decimal
from pathlib import Path

import pyarrow
import pyarrow.parquet
from psycopg import conninfo, errors, sql

from pipelines.normalize.test_normalize import (
    A,
    B,
    event,
    hit,
    match_document,
    normalize,
    person,
)
from pipelines.stream import INCREMENTAL, SIMULATION, Ledger
from pipelines.stream.test_stream import Match
from services.serving import (
    DEFINITION,
    SIMULATION_ROLE,
    VIEWS,
    CollectorRun,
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
    RunResult,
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
    load_run,
    publish_recent,
    publish_runs,
    publish_snapshot,
    read_ledger,
    reading,
    write_sessions,
)
from services.serving.contract import instant_key, phase_spans, progress

ROOT = Path(__file__).resolve().parents[2]
SIM = "00000000-0000-4000-8000-00000000000"
MATCHES = Contribution("*", "matches", "*", 1)


def revision(digit):
    return digit * 64 + "." + digit * 64


def gold(match_id, damage, digit="a", **changes):
    """A match with one hit of team 1 in phase 1."""
    return GoldMatch("steam", match_id, revision(digit), (
        MATCHES, Contribution("1", "team_damage", "1", 1, Decimal(damage))),
        **{"map": "Example", "mode": "squad-fpp", **changes})


def snapshot(name, *matches, **changes):
    return GoldSnapshot(name, "spark_batch_v1", matches, **changes)


def past(match_id, day, damage, late=None, phase_end=90, **changes):
    """A match of 90 s with phase 1 from second 10 and a hit at second 30."""
    facts = [CombatFact(5, "hit", Decimal(30), "1", "1", Decimal(damage))]
    if late is not None:
        facts.append(CombatFact(6, "hit", Decimal(80), "1", "1", Decimal(late)))
    total = sum(fact.damage for fact in facts)
    return GoldMatch(**{
        "shard": "steam", "match_id": match_id, "revision": revision("a"),
        "contributions": (MATCHES, Contribution("1", "team_damage", "1",
                                                len(facts), total)),
        "map": "Example", "mode": "squad-fpp",
        "start_at": f"2026-12-{day:02d}T00:00:00Z",
        "end_at": f"2026-12-{day:02d}T00:01:30Z",
        "timeline": Timeline(tuple(facts), (
            PhaseSpan("1", Decimal(10), Decimal(phase_end)),)), **changes})


def session(match_id="m9", damage=7, digit="a", last=50, phase="1", **changes):
    """A match on 2 December with a hit at second 30, seen up to second last."""
    def at(second):
        return f"2026-12-02T00:00:{second:02d}Z"

    events = (
        StreamEvent(0, "LogMatchStart", at(0), "d0"),
        StreamEvent(1, "LogPhaseChange", at(10), "d1", phase),
        StreamEvent(2, "LogPlayerTakeDamage", at(30), "d2", phase, "hit", "1", "2",
                    Decimal(damage)),
        StreamEvent(3, "LogPlayerPosition", at(last), "d3", phase))
    return StreamSession(**{
        "shard": "steam", "match_id": match_id, "revision": revision(digit),
        "status": "complete", "events": events, "contributions": (
            WindowContribution(0, "unknown", "events", "LogMatchStart", 1),
            WindowContribution(0, phase, "events", "other", 3),
            WindowContribution(0, phase, "hits", "1", 1, Decimal(damage))),
        "map": "Example", "mode": "squad-fpp", "source_type": "steam",
        "start_at": at(0), "teams": ("1", "2"), **changes})


class Failure(Exception):
    pass


class PureTest(unittest.TestCase):
    def test_instant_key_compares_every_digit(self):
        texts = ["2026-12-01T00:00:00Z", "2026-12-01T00:00:00.09Z",
                 "2026-12-01T00:00:00.0999999999Z", "2026-12-01T00:00:00.1Z",
                 "2026-12-01T00:00:01Z"]
        self.assertEqual(sorted(reversed(texts), key=instant_key), texts)
        self.assertEqual(instant_key("2026-12-01T00:00:00.10Z"),
                         instant_key("2026-12-01T00:00:00.1Z"))

    def test_phase_spans(self):
        marks = [(Decimal(at), phase) for at, phase in (
            (-5, "1"), (20, "2"), (30, "2"), (40, "unknown"), (50, "3"))]
        self.assertEqual(
            [(s.phase, s.begin_s, s.end_s) for s in phase_spans(marks, Decimal(60))],
            [("1", 0, 20), ("2", 20, 40), ("3", 50, 60)])
        marks.append((Decimal(55), "1"))
        self.assertEqual([s.phase for s in phase_spans(marks, Decimal(60))],
                         ["2", "3"])

    def test_phase_that_ends_at_once_has_no_span(self):  # R06
        marks = [(Decimal(at), phase) for at, phase in (
            (10, "1"), (50, "2"), (50, "3"))]
        self.assertEqual(
            [(s.phase, s.begin_s, s.end_s) for s in phase_spans(marks, Decimal(50))],
            [("1", 10, 50), ("3", 50, 50)])

    def test_progress(self):
        place = progress(session())
        self.assertEqual(
            (place.elapsed_s, place.phase, place.phase_s, place.window_s,
             place.hits, place.damage, place.window_hits),
            (50, "1", 40, 50, 1, 7, 1))
        self.assertIsNone(progress(session(start_at=None)).elapsed_s)

    def test_compose_file(self):
        text = (ROOT / "infra/compose/postgres.yaml").read_text("utf-8")
        self.assertIn('"127.0.0.1:5432:5432"', text)
        self.assertIn("../../db/serving.sql:/docker-entrypoint-initdb.d/", text)
        self.assertIn("${WWDM_PG_PASSWORD:?", text)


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
        self.dsn = conninfo.make_conninfo(os.environ["WWDM_PG_DSN"], dbname=name)
        self.conn = self.connection()
        install(self.conn)

    def connection(self):
        conn = connect(self.dsn)
        self.addCleanup(conn.close)
        return conn

    def publish(self, *matches, name=None, **changes):
        generation = current(self.conn)["generation"]
        return publish_snapshot(
            self.conn, snapshot(name or f"S{generation + 1}", *matches, **changes),
            expected_generation=generation)

    def totals(self, conn=None):
        state = canonical_state(conn or self.conn)
        return state["match_count"], state["damage"]

    def count(self, table):
        return self.conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]

    def ledger(self, mode, match):
        """Sessions of a complete replay through the real ledger."""
        path = self.root / uuid.uuid4().hex / "ledger.db"
        with Ledger(path, mode, data_root=self.root / "data",
                    manifest_dir=self.root / "manifests") as ledger:
            ledger.process(match.events() + match.controls() + match.events(2))
        return list(read_ledger(path, mode, playback_speeds={SIM + "1": 30}))

    # AC1 and AC3

    def test_f010(self):
        telemetry = [event("LogMatchStart", 0), event("LogPhaseChange", 10, phase=1),
                     hit(20, A, B, 0), hit(30, A, B, 0), event("LogMatchEnd", 90)]
        live = Match(self.root, "m2", telemetry, None)
        self.publish(gold("m1", 10))
        self.assertEqual(self.totals(), (1, 10))
        for _ in range(2):  # the second time is a retry
            self.assertEqual(
                publish_recent(self.conn, self.ledger(INCREMENTAL, live)), 1)
            self.assertEqual(self.totals(), (2, 30))
        self.assertEqual({row["match_id"] for row in fetch(self.conn, "recent")},
                         {"m2"})
        self.assertEqual(self.count("serving.event_ledger"), 5)

        covered = dataclasses.replace(
            gold("m2", 20), revision=live.revision, contributions=(
                MATCHES, Contribution("1", "team_damage", "1", 2, Decimal(20))))
        before = fetch(self.conn, "unified_totals")
        self.publish(gold("m1", 10), covered)
        self.assertEqual(self.totals(), (2, 30))
        self.assertEqual(fetch(self.conn, "recent"), [])
        after = fetch(self.conn, "unified_totals")
        for row in before + after:
            del row["generation"]
        self.assertEqual(before, after)
        publish_recent(self.conn, self.ledger(INCREMENTAL, live))
        self.assertEqual(self.totals(), (2, 30))

        self.publish(gold("m1", 10), gold("m2", 15, "c"))
        self.assertEqual(self.totals(), (2, 25))
        self.assertEqual(fetch(self.conn, "pending"), [])

        state = canonical_state(self.conn)
        for number in "12":
            replay = Match(self.root, "m2", telemetry, SIM + number)
            for _ in range(2):
                write_sessions(self.conn, self.ledger(SIMULATION, replay))
            self.assertEqual(canonical_state(self.conn), state)
        rows = fetch(self.conn, "session_view")
        self.assertEqual([(row["simulation_id"], row["status"], row["damage"],
                           row["elapsed_s"], row["phase"], row["playback_speed"])
                          for row in rows],
                         [(SIM + "1", "complete", 20, 90, "1", 30),
                          (SIM + "2", "complete", 20, 90, "1", None)])

    def test_two_shards_with_one_match_id(self):  # F007
        self.publish(gold("m1", 10), dataclasses.replace(gold("m1", 20),
                                                         shard="kakao"))
        self.assertEqual(self.totals(), (2, 30))

    def test_only_complete_sessions_become_recent(self):
        publish_recent(self.conn, [session(status="open", reason="missing_MatchEnd")])
        self.assertEqual(self.totals(), (0, None))
        publish_recent(self.conn, [session()])
        self.assertEqual(self.totals(), (1, 7))
        publish_recent(self.conn, [session(status="incomplete")])
        self.assertEqual(self.totals(), (1, 7))
        self.assertEqual(self.conn.execute(
            "SELECT status FROM serving.run_status").fetchall(), [("incomplete",)])

    def test_writers_refuse_the_other_path(self):
        with self.assertRaises(InvalidInput):
            publish_recent(self.conn, [session(simulation_id=SIM + "1")])
        with self.assertRaises(InvalidInput):
            write_sessions(self.conn, [session()])
        self.assertEqual(self.count("serving.run_status"), 0)
        self.assertEqual(self.count("simulation.sessions"), 0)
        path = self.root / "b" / "ledger.db"
        Ledger(path, SIMULATION, data_root=self.root / "data",
               manifest_dir=self.root / "manifests").close()
        with self.assertRaises(InvalidInput):
            list(read_ledger(path, INCREMENTAL))

    def test_simulation_role_cannot_write_canonical_tables(self):
        self.publish(gold("m1", 10))
        state = canonical_state(self.conn)
        tables = [name for name, in self.conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'serving'")]
        self.assertGreater(len(tables), 10)
        other = self.connection()
        other.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(SIMULATION_ROLE)))
        for table in tables:
            for query in ("INSERT INTO {} DEFAULT VALUES", "DELETE FROM {}",
                          "TRUNCATE {} CASCADE"):
                with self.subTest(table=table, query=query), \
                        self.assertRaises(errors.InsufficientPrivilege):
                    other.execute(sql.SQL(query).format(
                        sql.Identifier("serving", table)))
        with self.assertRaises(errors.InsufficientPrivilege):
            other.execute("UPDATE serving.active_snapshot SET generation = 9")
        self.assertEqual(canonical_state(self.conn), state)

    def test_simulation_keeps_its_revision(self):
        write_sessions(self.conn, [session(simulation_id=SIM + "1")])
        with self.assertRaises(Conflict):
            write_sessions(self.conn, [session(simulation_id=SIM + "1", digit="b")])
        row, = fetch(self.conn, "session_view")
        self.assertEqual(row["revision"], revision("a"))

    # AC2

    def test_failure_rolls_back_and_readers_see_whole_generations(self):
        self.publish(gold("m1", 10), gold("m2", 20))
        state = canonical_state(self.conn)
        new = snapshot("S2", gold("m1", 10), gold("m2", 15, "b"), gold("m3", 1))
        for wanted in ("loaded", "switched"):
            def fail(step):
                if step == wanted:
                    raise Failure
            with self.subTest(wanted), self.assertRaises(Failure):
                publish_snapshot(self.conn, new, expected_generation=1,
                                 after_write=fail)
            self.assertEqual(canonical_state(self.conn), state)
            self.assertEqual(self.count("serving.snapshots"), 1)

        first, second = self.connection(), self.connection()
        seen = []
        with reading(first):
            self.assertEqual(len(fetch(first, "historical", metric="matches")), 2)
            publish_snapshot(
                self.conn, new, expected_generation=1,
                after_write=lambda step: seen.append(self.totals(second)))
            self.assertEqual(
                sum(row["damage"] for row in fetch(first, "unified_totals")), 30)
        self.assertEqual(seen, [(2, 30), (2, 30)])
        self.assertEqual(self.totals(first), (3, 26))
        self.assertEqual(self.totals(second), (3, 26))

    def test_failure_in_recent_keeps_the_old_revision(self):
        def fail(step):
            raise Failure

        publish_recent(self.conn, [session()])
        with self.assertRaises(Failure):
            publish_recent(self.conn, [session(damage=9, digit="b")],
                           after_write=fail)
        self.assertEqual(self.totals(), (1, 7))
        publish_recent(self.conn, [session(damage=9, digit="b")])
        self.assertEqual(self.totals(), (1, 9))
        publish_recent(self.conn, [session()])  # a retry of the old revision
        self.assertEqual(self.totals(), (1, 9))

    def test_stale_writer_retry_and_conflict(self):
        first = snapshot("S1", gold("m1", 10))
        result = publish_snapshot(self.conn, first, expected_generation=0)
        self.assertEqual((result.generation, result.reused), (1, False))
        again = publish_snapshot(self.conn, first, expected_generation=0)
        self.assertEqual((again.generation, again.reused), (1, True))
        with self.assertRaises(StaleWriter):
            publish_snapshot(self.conn, snapshot("S0", gold("m1", 99)),
                             expected_generation=0)
        with self.assertRaises(Conflict):
            publish_snapshot(self.conn, snapshot("S1", gold("m1", 11)),
                             expected_generation=1)
        self.publish(gold("m1", 12))
        with self.assertRaises(StaleWriter):
            publish_snapshot(self.conn, first, expected_generation=1)
        self.assertEqual(self.totals(), (1, 12))
        publish_snapshot(self.conn, first, expected_generation=2)  # recovery
        self.assertEqual(self.totals(), (1, 10))
        self.assertEqual(self.count("serving.snapshots"), 2)

    def test_new_revision_of_a_covered_match_is_pending(self):
        self.publish(gold("m9", 5))
        publish_recent(self.conn, [session(damage=8, digit="b")])
        self.assertEqual(self.totals(), (1, 5))
        row, = fetch(self.conn, "pending")
        self.assertEqual((row["covered_revision"], row["pending_revision"]),
                         (revision("a"), revision("b")))
        self.publish(gold("m9", 8, "b"))
        self.assertEqual((self.totals(), fetch(self.conn, "pending")), ((1, 8), []))

    def test_failed_repair_keeps_the_covered_match(self):  # R01
        failed = (FailedMatch("steam", "m2", "match", "invalid_json"),)
        self.publish(gold("m1", 10), past(
            "m2", 1, 20, participants=(Participant("p1", "k1", "1"),),
            teams=(Team("1", 1),),
            quality=(Quality("event", "LogMatchEnd", True, None, 4, 3, 1),)))
        tables = ("coverage", "contributions", "participants", "teams", "quality",
                  "phases", "combat_facts")
        rows = {table: self.count("serving." + table) for table in tables}
        for generation in (2, 3):  # the repair fails twice
            self.publish(gold("m1", 10), failed=failed)
            self.assertEqual(self.totals(), (2, 30))
            row, = fetch(self.conn, "pending")
            self.assertEqual(
                (row["generation"], row["match_id"], row["covered_revision"],
                 row["pending_revision"], row["pending_status"]),
                (generation, "m2", revision("a"), None, "failed"))
            self.assertEqual({table: self.count("serving." + table)
                              for table in tables},
                             {table: n * generation for table, n in rows.items()})
            self.assertEqual(current(self.conn)["match_count"], 2)
        again = publish_snapshot(
            self.conn, snapshot("S3", gold("m1", 10), failed=failed),
            expected_generation=2)
        self.assertEqual((again.generation, again.reused), (3, True))

        # Path A knows the new revision, but the covered one still counts.
        publish_recent(self.conn, [session("m2", 15, "c")])
        self.assertEqual(self.totals(), (2, 30))
        row, = fetch(self.conn, "pending")
        self.assertEqual((row["pending_revision"], row["pending_status"]),
                         (revision("c"), "complete"))

        self.publish(gold("m1", 10), gold("m2", 15, "c"))
        self.assertEqual((self.totals(), fetch(self.conn, "pending")), ((2, 25), []))

    def test_failed_match_that_cannot_be_kept_is_refused(self):  # R01
        failed = (FailedMatch("steam", "m2", "match", "invalid_json"),)
        old = snapshot("S1", gold("m1", 10), failed=failed)
        publish_snapshot(self.conn, old, expected_generation=0)
        self.assertEqual((self.totals(), fetch(self.conn, "pending")), ((1, 10), []))
        self.publish(gold("m1", 10), gold("m2", 20))
        state = canonical_state(self.conn)
        for name, new in {
                "loaded before": old,
                "metric_version": GoldSnapshot("S3", "other", (gold("m1", 10),),
                                               failed),
                "definition": snapshot("S3", gold("m1", 10), failed=failed,
                                       definition="other")}.items():
            with self.subTest(name), self.assertRaises(InvalidInput):
                publish_snapshot(self.conn, new, expected_generation=2)
            self.assertEqual(canonical_state(self.conn), state)
            self.assertEqual(current(self.conn)["generation"], 2)
            self.assertEqual(self.count("serving.snapshots"), 2)

        self.publish(gold("m1", 10), failed=failed)
        self.assertEqual(self.totals(), (2, 30))
        self.assertEqual([row["match_id"] for row in fetch(self.conn, "pending")],
                         ["m2"])
        self.publish(gold("m1", 10), gold("m2", 15, "c"))
        self.assertEqual((self.totals(), fetch(self.conn, "pending")), ((2, 25), []))

    def test_older_version_is_refused(self):  # R03
        def versions(**changes):
            first = session(**changes)
            late = StreamEvent(4, "LogPlayerTakeDamage", "2026-12-02T00:00:40Z", "d4",
                               "1", "hit", "1", "2", Decimal(3))
            return first, dataclasses.replace(
                first, version=2, events=(*first.events, late), contributions=(
                    WindowContribution(0, "unknown", "events", "LogMatchStart", 1),
                    WindowContribution(0, "1", "events", "other", 4),
                    WindowContribution(0, "1", "hits", "1", 2, Decimal(10))))

        first, second = versions()
        publish_recent(self.conn, [first])
        publish_recent(self.conn, [second, second])
        with self.assertRaises(StaleWriter):
            publish_recent(self.conn, [first])
        self.assertEqual(self.totals(), (1, 10))
        self.assertEqual(self.count("serving.event_ledger"), 5)
        self.assertEqual(self.conn.execute(
            "SELECT version, event_count FROM serving.run_status").fetchall(),
            [(2, 5)])

        first, second = versions(simulation_id=SIM + "1")
        write_sessions(self.conn, [first])
        write_sessions(self.conn, [second, second])
        rows = fetch(self.conn, "session_view")
        with self.assertRaises(StaleWriter):
            write_sessions(self.conn, [first])
        self.assertEqual(fetch(self.conn, "session_view"), rows)
        self.assertEqual((rows[0]["version"], rows[0]["damage"]), (2, 10))
        self.assertEqual(self.count("simulation.event_ledger"), 5)
        self.assertEqual(self.conn.execute(
            "SELECT sum(value) FROM simulation.contributions").fetchone(), (10,))

    def test_input_that_does_not_reconcile_is_refused(self):
        good = past("m1", 1, 5)
        cases = {
            "no matches": snapshot("S"),
            "same match twice": snapshot("S", good, good),
            "no match row": snapshot("S", dataclasses.replace(
                good, contributions=good.contributions[1:])),
            "other damage": snapshot("S", dataclasses.replace(
                good, contributions=gold("m1", 6).contributions)),
            "revision": snapshot("S", dataclasses.replace(good, revision="r1")),
            "nan": snapshot("S", gold("m1", "NaN")),
        }
        for name, bad in cases.items():
            with self.subTest(name), self.assertRaises(InvalidInput):
                publish_snapshot(self.conn, bad, expected_generation=0)
        with self.assertRaises(InvalidInput):
            publish_recent(self.conn, [session(events=session().events[1:])])
        with self.connection() as other, other.transaction(), \
                self.assertRaises(ServingError):
            publish_snapshot(other, snapshot("S", good), expected_generation=0)
        self.assertEqual(self.count("serving.snapshots"), 0)

    # AC4

    def test_f012_baseline(self):
        self.publish(
            past("before", 1, 5, late=40), past("after", 3, 50), past("m9", 1, 100),
            past("map", 1, 70, map="Other"), past("mode", 1, 70, mode="solo"),
            past("short", 1, 70, phase_end=49),
            past("open", 1, 70, start_at=None, end_at=None, timeline=None))
        write_sessions(self.conn, [session(simulation_id=SIM + "1")],
                       baseline_min_matches=1)
        write_sessions(self.conn, [session(simulation_id=SIM + "2")],
                       baseline_min_matches=2)
        self.publish(past("later", 1, 33))  # the baseline stays pinned
        write_sessions(self.conn, [session(simulation_id=SIM + "1", last=51)])

        enough, few = fetch(self.conn, "session_view")
        self.assertEqual(
            [enough[name] for name in (
                "baseline_snapshot_id", "baseline_n", "baseline_reason", "damage",
                "baseline_damage", "damage_delta", "hits_delta", "kills_delta",
                "window_hits_per_minute_delta")],
            ["S1", 1, None, 7, 5, 2, 0, 0, 0])
        self.assertEqual(
            [few[name] for name in (
                "baseline_n", "baseline_min_matches", "baseline_reason", "damage",
                "baseline_damage", "damage_delta", "hits_delta",
                "baseline_window_hits_per_minute")],
            [1, 2, "insufficient_sample", 7, None, None, None, None])
        self.assertEqual(few["window_hits_per_minute"], Decimal("1.2"))

    def test_baseline_ends_strictly_before_the_start(self):
        start = "2026-12-02T00:00:00Z"
        self.publish(past("m1", 1, 5, end_at=start),
                     past("m2", 1, 9, end_at="2026-12-01T23:59:59.9999999999Z"))
        write_sessions(self.conn, [session(simulation_id=SIM + "1")],
                       baseline_min_matches=1)
        row, = fetch(self.conn, "session_view")
        self.assertEqual((row["baseline_n"], row["baseline_damage"]), (1, 9))

    def test_missing_cutoff_stays_pinned(self):  # R02
        early = session(simulation_id=SIM + "1")
        write_sessions(self.conn, [early], baseline_min_matches=2)
        self.publish(past("before", 1, 5))
        for again in (early, session(simulation_id=SIM + "1", last=51)):
            write_sessions(self.conn, [again], baseline_min_matches=1)
            row, = fetch(self.conn, "session_view")
            self.assertEqual(
                [row[name] for name in (
                    "baseline_reason", "baseline_snapshot_id", "baseline_min_matches",
                    "baseline_n", "baseline_damage", "damage_delta", "damage")],
                ["no_cutoff", None, 2, 0, None, None, 7])
        write_sessions(self.conn, [session(simulation_id=SIM + "2")],
                       baseline_min_matches=1)
        row, = fetch(self.conn, "session_view", simulation_id=SIM + "2")
        self.assertEqual((row["baseline_snapshot_id"], row["baseline_damage"]),
                         ("S1", 5))

    def test_short_history_only_lacks_the_window_rate(self):  # R04
        def history(match_id, begin, at, damage):
            return past(match_id, 1, damage, timeline=Timeline(
                (CombatFact(5, "hit", Decimal(at), "1", "1", Decimal(damage)),),
                (PhaseSpan("1", Decimal(begin), Decimal(begin + 10)),)))

        def late_phase(number):
            """Second 50 of a match whose phase 1 began at second 40."""
            base = session(simulation_id=SIM + str(number))
            times = ("00", "40", "45", "50")
            return dataclasses.replace(base, events=tuple(
                dataclasses.replace(item, event_time=f"2026-12-02T00:00:{second}Z")
                for item, second in zip(base.events, times)))

        short = history("short", 10, 15, 5)
        self.publish(short)
        write_sessions(self.conn, [late_phase(1)], baseline_min_matches=1)
        self.publish(short, history("long", 40, 45, 9))
        write_sessions(self.conn, [late_phase(2)], baseline_min_matches=1)
        write_sessions(self.conn, [late_phase(3)], baseline_min_matches=2)
        names = ("baseline_n", "baseline_window_n", "baseline_reason",
                 "baseline_hits", "baseline_damage", "damage_delta",
                 "baseline_window_hits_per_minute", "window_hits_per_minute_delta")
        self.assertEqual(
            [[row[name] for name in names]
             for row in fetch(self.conn, "session_view")],
            [[1, 0, None, 1, 5, 2, None, None],
             [2, 1, None, 1, 7, 0, Decimal("1.2"), 0],
             [2, 1, None, 1, 7, 0, None, None]])

    def test_baseline_stops_at_the_next_phase_marker(self):  # R06
        def history(*hits):
            """Phase 1 begins at second 10 and phase 2 at second 50, index 7."""
            facts = tuple(CombatFact(index, "hit", Decimal(at), phase, "1",
                                     Decimal(damage))
                          for index, at, phase, damage in hits)
            rows = tuple(Contribution(phase, "team_damage", "1", 1, Decimal(damage))
                         for _, _, phase, damage in hits)
            marks = ((Decimal(10), "1"), (Decimal(50), "2"))
            return past("before", 1, 0, contributions=(MATCHES, *rows),
                        timeline=Timeline(facts, phase_spans(marks, Decimal(90))))

        def second_phase(number):
            """Second 50 of a match whose phase 2 began at second 50."""
            base = session(simulation_id=SIM + str(number), phase="2")
            return dataclasses.replace(base, events=(base.events[0], *(
                dataclasses.replace(item, event_time="2026-12-02T00:00:50Z")
                for item in base.events[1:])))

        after = (8, 50, "2", 10)
        self.publish(history(after))
        write_sessions(self.conn, [session(simulation_id=SIM + "1")],
                       baseline_min_matches=1)
        self.publish(history((0, 5, "unknown", 1), (6, 50, "1", 3), after))
        write_sessions(self.conn, [session(simulation_id=SIM + "2"),
                                   second_phase(3)], baseline_min_matches=1)
        names = ("baseline_n", "baseline_window_n", "baseline_reason",
                 "baseline_hits", "baseline_damage", "hits_delta", "damage_delta",
                 "baseline_window_hits_per_minute", "window_hits_per_minute_delta")
        self.assertEqual(
            [[row[name] for name in names]
             for row in fetch(self.conn, "session_view")],
            [[1, 1, None, 0, 0, 1, 7, 0, Decimal("1.2")],
             [1, 1, None, 2, 4, -1, 3, Decimal("2.4"), Decimal("-1.2")],
             # Hits of earlier phases at the first second of a phase still count.
             [1, 1, None, 3, 14, -2, -7, Decimal("3.6"), Decimal("-2.4")]])

    def test_baseline_reasons(self):
        write_sessions(self.conn, [session(simulation_id=SIM + "0")])
        self.publish(past("before", 1, 5))
        cases = {"start_unverified": {"start_at": None},
                 "cohort_unknown": {"map": "unknown"},
                 "phase_unknown": {"phase": "unknown"},
                 "definition_mismatch": {"definition": "other"}}
        for number, changes in enumerate(cases.values(), 1):
            write_sessions(self.conn, [session(simulation_id=SIM + str(number),
                                               **changes)], baseline_min_matches=1)
        rows = fetch(self.conn, "session_view")
        self.assertEqual([row["baseline_reason"] for row in rows],
                         ["no_cutoff", *cases])
        self.assertEqual({(row["baseline_n"], row["baseline_damage"],
                           row["damage_delta"]) for row in rows}, {(0, None, None)})

    def test_session_details(self):
        base = session(simulation_id=SIM + "1")
        kill = StreamEvent(4, "LogPlayerKillV2", "2026-12-02T00:00:40Z", "d4", "1",
                           "kill", "2", "1")
        write_sessions(self.conn, [dataclasses.replace(
            base, teams=("1", "2", "3"), events=(*base.events, kill),
            contributions=(*base.contributions,
                           WindowContribution(0, "1", "events", "kill", 1),
                           WindowContribution(0, "1", "kills", "2", 1)))])
        self.assertEqual(
            [(row["place"], row["team_id"], row["kills"], row["damage"])
             for row in fetch(self.conn, "session_teams")],
            [(1, "2", 1, 0), (2, "1", 0, 7), (3, "3", 0, 0)])
        row, = fetch(self.conn, "session_feed", simulation_id=SIM + "1")
        self.assertEqual((row["position"], row["killer_team"], row["victim_team"]),
                         (3, "2", "1"))
        self.assertEqual(
            [(row["phase"], row["events"], row["hits"], row["damage"])
             for row in fetch(self.conn, "session_windows")],
            [("1", 4, 1, 7), ("unknown", 1, 0, 0)])

    def test_history_shares_and_missing_denominators(self):
        rows = (
            MATCHES, Contribution("1", "team_damage", "1", 4, Decimal(40)),
            Contribution("1", "weapon_hits", "X", 2, Decimal(20), "[0,10)"),
            Contribution("1", "weapon_hits", "X", 1, Decimal(10), "[10,25)"),
            Contribution("1", "weapon_hits", "Y", 1, Decimal(5), "[0,10)"),
            Contribution("1", "weapon_hits", "unknown", 1, Decimal(5), "[0,10)"),
            Contribution("1", "damage_by_distance", "[0,10)", 4, Decimal(40)),
            Contribution("1", "combat_density", "observed", 4, Decimal(120)),
            Contribution("*", "third_party", "*", None, status="unavailable",
                         reason="rule_not_run"))
        self.publish(dataclasses.replace(gold("m1", 1), contributions=rows),
                     GoldMatch("steam", "m2", revision("b"), (MATCHES,), map="Other",
                               roster_valid=False))
        weapons = {row["weapon_id"]: row for row in fetch(
            self.conn, "history_weapons", phase="*")}
        self.assertEqual({name: (row["hits"], row["hit_share"], row["kill_share"])
                          for name, row in weapons.items()},
                         {"X": (3, Decimal("0.75"), None),
                          "Y": (1, Decimal("0.25"), None),
                          "unknown": (1, None, None)})
        known, invalid = fetch(self.conn, "history_combat", phase="*")
        self.assertEqual((known["hits"], known["damage_per_hit"],
                          known["hits_per_minute"]), (4, 10, 2))
        self.assertEqual([invalid[name] for name in (
            "match_count", "missing_count", "hits", "damage", "hits_per_minute")],
            [1, 1, None, None, None])
        row, = fetch(self.conn, "history_distribution", phase="1")
        self.assertEqual((row["average"], row["share"]), (10, 1))
        row, = fetch(self.conn, "historical", metric="third_party")
        self.assertEqual((row["n"], row["status"]), (None, "unavailable"))
        self.assertEqual(fetch(self.conn, "unified", metric="third_party"), [])

    def test_overview_and_tournament(self):
        people = (Participant("p1", "k1", "1"), Participant("p2", None, "2"))
        self.publish(
            gold("m1", 10, participants=people, teams=(Team("1", 1),),
                 quality=(Quality("event", "LogMatchEnd", True, None, 4, 3, 1),)),
            gold("m2", 20, participants=people[:1]),
            gold("m3", 30, source_type="tournament", tournament_id="t1",
                 teams=(Team("1", 2), Team("2", 1))),
            failed=(FailedMatch("steam", "m4", "match", "invalid_json"),))
        steam, other = fetch(self.conn, "overview")
        self.assertEqual([steam[name] for name in (
            "match_count", "participant_count", "missing_player_key",
            "event_index_count", "bot_count")], [2, 3, 1, 4, 0])
        self.assertEqual(other["tournament_id"], "t1")
        keys = {(row["shard"], row["player_key"])
                for row in fetch(self.conn, "overview_participants")}
        self.assertEqual(keys, {("steam", "k1"), ("steam", None)})
        row, = fetch(self.conn, "overview_quality")
        self.assertEqual(row["accepted_rate"], Decimal("0.75"))
        row, = fetch(self.conn, "overview_failures")
        self.assertEqual(row["reason"], "invalid_json")
        self.assertEqual([(row["match_id"], row["team_id"], row["rank"],
                           row["damage"]) for row in fetch(self.conn, "tournament")],
                         [("m3", "1", 2, 30), ("m3", "2", 1, 0)])

    # TASK-011, CR-011-02

    def link(self, *runs, snapshot_id="S1"):
        return publish_runs(self.conn, runs, snapshot_id=snapshot_id,
                            metric_version="spark_batch_v1")

    def runs(self, **filters):
        """{run_id: complete matches} after a filter."""
        found = {}
        for row in fetch(self.conn, "overview_runs", **filters):
            count = row["complete_count"]
            found[row["run_id"]] = (None if count is None
                                    else found.get(row["run_id"], 0) + count)
        return found

    def test_runs_count_complete_matches_once(self):
        self.publish(gold("m1", 10), gold("m2", 20, map="Other"),
                     gold("m3", 5, mode="solo"))
        self.assertEqual(self.runs(), {None: None})
        self.assertEqual({row["reason"] for row in fetch(self.conn, "overview_runs")},
                         {"run_results_missing"})
        overview = fetch(self.conn, "overview")
        first = CollectorRun("r1", (
            RunResult("steam", "m1", "complete"), RunResult("steam", "m2", "complete"),
            RunResult("steam", "m2", "complete"), RunResult("steam", "m3", "failed"),
            RunResult("steam", "gone", "complete")))
        second = CollectorRun("r2", (  # m1 was repaired, m2 was good, m3 is new
            RunResult("steam", "m1", "complete"), RunResult("steam", "m2", "skipped"),
            RunResult("steam", "m3", "complete")))
        third = CollectorRun("r3", (RunResult("steam", "m1", "pending"),))
        self.assertEqual(self.link(first, second, third, CollectorRun("r4")), 4)
        self.assertEqual(self.link(first, second), 0)
        self.assertEqual(self.runs(), {"r1": 2, "r2": 2, "r3": 0, "r4": 0})
        self.assertEqual(self.runs(map="Example"), {"r1": 1, "r2": 2, "r3": 0, "r4": 0})
        self.assertEqual(self.runs(map="Other"), {"r1": 1, "r2": 0, "r3": 0, "r4": 0})
        self.assertEqual(
            {(row["run_id"], row["uncovered_complete_count"], row["reason"])
             for row in fetch(self.conn, "overview_runs")},
            {("r1", 1, None), ("r2", 0, None), ("r3", 0, None), ("r4", 0, None)})
        self.assertEqual(fetch(self.conn, "overview"), overview)

        self.publish(gold("m1", 10))  # its runs are not known yet
        self.assertEqual(self.runs(), {None: None})
        self.link(second, snapshot_id="S2")
        self.assertEqual(self.runs(), {"r2": 1})

    def test_runs_that_do_not_fit_are_refused(self):
        self.publish(gold("m1", 10))
        good = RunResult("steam", "m1", "complete")
        self.link(CollectorRun("r1", (good,)))
        with self.assertRaises(Conflict):
            self.link(CollectorRun("r2", (good,)), CollectorRun("r1"))
        with self.assertRaises(InvalidInput):
            self.link(CollectorRun("r2", (good,)), snapshot_id="other")
        for name, results in {
                "two results": (good, RunResult("steam", "m1", "failed")),
                "outcome": (RunResult("steam", "m1", "done"),),
                "path": (RunResult("steam", "../m1", "complete"),)}.items():
            with self.subTest(name), self.assertRaises(InvalidInput):
                self.link(CollectorRun("r2", results))
        self.assertEqual(self.runs(), {"r1": 1})

    def test_load_run(self):
        path = self.root / "runs" / "r1" / "results.jsonl"
        path.parent.mkdir(parents=True)
        line = json.dumps({
            "shard": "steam", "match_id": "m1", "outcome": "complete", "stage": "",
            "reason": "", "attempts": 1, "duration_ms": 5, "downloaded_bytes": 9})
        path.write_text(line + "\n")
        self.assertEqual(load_run(path), CollectorRun(
            "r1", (RunResult("steam", "m1", "complete"),)))
        path.write_text("")
        self.assertEqual(load_run(path), CollectorRun("r1"))
        for text in (line + "\n" + line[:20], "[]\n", "{}\n"):
            path.write_text(text)
            with self.subTest(text), self.assertRaises(InvalidInput):
                load_run(path)
        with self.assertRaises(InvalidInput):
            load_run(path.with_name("missing"))

    def test_overview_knows_how_many_sizes_are_missing(self):
        self.publish(gold("m1", 10, source_bytes=100), gold("m2", 20))
        row, = fetch(self.conn, "overview")
        self.assertEqual((row["match_count"], row["source_bytes"],
                          row["source_bytes_count"]), (2, 100, 1))

    def test_every_view_is_readable_by_the_reader_role(self):
        self.conn.execute("SET ROLE wwdm_reader")
        for view in VIEWS:
            with self.subTest(view):
                self.assertEqual(len(fetch(self.conn, view)),
                                 1 if view == "current_snapshot" else 0)
        with self.assertRaises(errors.InsufficientPrivilege):
            self.conn.execute("SELECT * FROM serving.contributions")
        with self.assertRaises(errors.InsufficientPrivilege):
            self.conn.execute("SELECT * FROM collection.run_results")

    def test_install_twice(self):
        self.publish(gold("m1", 10))
        install(self.conn)
        self.assertEqual(self.totals(), (1, 10))
        self.conn.execute("UPDATE serving.layout SET version = 99")
        with self.assertRaises(ServingError):
            install(self.conn)

    # Batch files

    def batch(self, *extra, untimed=()):
        """Files of a batch as TASK-007 writes them, without Spark.

        extra telemetry starts at event_index 5. The indexes in untimed get a null
        event_at.
        """
        telemetry = [
            event("LogMatchStart", 0), event("LogPhaseChange", 10, phase=1),
            hit(20, A, B, 0),
            event("LogPlayerKillV2", 70, killer=person(A), victim=person(B)),
            event("LogMatchEnd", 90), *extra]
        tables = normalize(telemetry, match_document()).tables
        for row in tables["events"]:
            if row["event_index"] in untimed:
                row["event_at"] = None
        key = {"shard": "steam", "match_id": "m1"}
        contributions = [
            {**key, "subdimension": "*", "status": "available", "reason": None,
             "phase": phase, "metric": metric, "dimension": dimension, "n": 1,
             "value": value}
            for phase, metric, dimension, value in (
                ("*", "matches", "*", None),
                ("1", "team_damage", "1", Decimal("10.000000000")),
                ("1", "team_kills", "1", None))]
        root = self.root / uuid.uuid4().hex
        files = {}
        for name, rows in {
                "gold/contributions/part-0.parquet": contributions,
                **{f"silver/{table}/part_shard=steam/part_date=2026-12/a.parquet":
                   tables[table] for table in (
                       "matches", "participants", "teams", "quality", "events",
                       "kill_events")}}.items():
            path = root / name
            path.parent.mkdir(parents=True)
            pyarrow.parquet.write_table(pyarrow.Table.from_pylist(rows), path)
            files[name] = {"sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
        entry = {**key, "status": "normalized", "stage": None, "reason": None,
                 "match_sha256": "a" * 64, "telemetry_sha256": "b" * 64}
        (root / "manifest.json").write_text(json.dumps({
            "batch_version": "spark_batch_v1", "batch_id": "b1", "snapshot_id": "s",
            "config": {"hit_rule": "valid_for_combat_v1",
                       "kill_rule": "linked_opposing_teams_v1"},
            "files": files,
            "matches": [entry, {**entry, "match_id": "m2", "status": "failed",
                                "stage": "match", "reason": "invalid_json"}]}))
        return root

    def test_load_batch(self):
        loaded = load_batch(self.batch())
        match, = loaded.matches
        self.assertEqual((loaded.definition, match.revision, len(loaded.failed)),
                         (DEFINITION, "a" * 64 + "." + "b" * 64, 1))
        self.assertEqual(
            [(fact.event_index, fact.kind, fact.elapsed_s, fact.phase, fact.team,
              fact.damage) for fact in match.timeline.facts],
            [(2, "hit", 20, "1", "1", 10), (3, "kill", 70, "1", "1", None)])
        self.assertEqual(match.timeline.phases,
                         (PhaseSpan("1", Decimal(10), Decimal(90)),))
        publish_snapshot(self.conn, loaded, expected_generation=0)
        self.assertEqual(self.totals(), (1, 10))
        self.assertEqual(canonical_state(self.conn)["kills"], 1)

    def test_events_without_time_only_leave_the_baseline(self):  # R05
        later = event("LogPhaseChange", 80, phase=2)
        # name: (batch, number of facts or None without timeline, phases, baseline_n)
        cases = {
            "all timed": (self.batch(), 2, ["1"], 1),
            "only marker": (self.batch(untimed={1}), 2, [], 0),
            "later marker": (self.batch(later, untimed={5}), 2, [], 0),
            "hit": (self.batch(untimed={2}), None, None, 0),
            "kill": (self.batch(untimed={3}), None, None, 0)}
        for number, (name, (root, facts, phases, n)) in enumerate(cases.items()):
            with self.subTest(name):
                loaded = dataclasses.replace(load_batch(root), snapshot_id=name)
                match, = loaded.matches
                if facts is None:
                    self.assertIsNone(match.timeline)
                else:
                    self.assertEqual(len(match.timeline.facts), facts)
                    self.assertEqual([s.phase for s in match.timeline.phases], phases)
                result = publish_snapshot(self.conn, loaded,
                                          expected_generation=number)
                self.assertEqual(result.generation, number + 1)
                self.assertEqual(self.totals(), (1, 10))
                self.assertEqual(canonical_state(self.conn)["kills"], 1)
                self.assertTrue(match.quality)
                self.assertEqual(self.conn.execute(
                    "SELECT count(*) FROM serving.quality q "
                    "JOIN serving.active_snapshot a USING (load_id)").fetchone(),
                    (len(match.quality),))

                simulation_id = SIM + str(number)
                write_sessions(self.conn, [session(simulation_id=simulation_id)],
                               baseline_min_matches=1)
                row, = fetch(self.conn, "session_view", simulation_id=simulation_id)
                self.assertEqual(
                    (row["baseline_n"], row["baseline_damage"],
                     row["baseline_reason"]),
                    (1, 10, None) if n else (0, None, "insufficient_sample"))

    def test_changed_batch_is_refused(self):
        root = self.batch()
        path = root / "gold/contributions/part-0.parquet"
        content = path.read_bytes()
        path.write_bytes(content + b"x")
        with self.assertRaises(InvalidInput):
            load_batch(root)
        path.write_bytes(content)
        path.with_name("part-1.parquet").write_bytes(content)
        with self.assertRaises(InvalidInput):
            load_batch(root)
        with self.assertRaises(InvalidInput):
            load_batch(self.root / "missing")


if __name__ == "__main__":
    unittest.main()
