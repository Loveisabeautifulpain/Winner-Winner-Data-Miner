"""Unit tests of the ledger, and one run with real Kafka, Go and Spark.

Synthetic data only. The integration test needs the streaming runtime.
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

from pipelines.normalize.test_normalize import (
    A,
    B,
    C,
    event,
    hit,
    match_document,
    normalize,
    person,
    put_pair,
)
from pipelines.stream import (
    INCREMENTAL,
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

ROOT = Path(__file__).resolve().parents[2]
SIM = "00000000-0000-4000-8000-000000000001"
_offset = itertools.count()


def f009():
    """Hits at the second 60 and then 59, a kill and the end."""
    return [
        event("LogMatchStart", 0), hit(60, A, B, 0), hit(59, A, B, 0),
        event("LogPlayerKillV2", 70, killer=person(A), victim=person(B)),
        event("LogMatchEnd", 90),
    ]


def in_2019(telemetry):
    return json.loads(json.dumps(telemetry).replace("2026-12-01", "2019-06-01"))


class Match:
    """A Bronze pair with its frozen manifest, and its records."""

    def __init__(self, root, match_id="m1", telemetry=None, simulation_id=SIM,
                 document=None, manifest=True, tournament_id=None):
        self.telemetry = f009() if telemetry is None else telemetry
        self.match_id, self.simulation_id = match_id, simulation_id
        self.tournament_id = tournament_id
        self.shard = "tournament" if tournament_id else "steam"
        put_pair(root / "data", match_id, self.shard, self.telemetry, document)
        pair = json.loads((root / "data/bronze/manifests" / self.shard
                           / f"{match_id}.json").read_bytes())
        self.revision = f"{pair['match_sha256']}.{pair['telemetry_sha256']}"
        self.snapshot_id = "snap-" + match_id
        (root / "manifests").mkdir(exist_ok=True)
        if manifest:
            (root / f"manifests/{self.snapshot_id}.json").write_text(json.dumps({
                "schema_version": 1, "snapshot_id": self.snapshot_id,
                "matches": [{"source_type": self.shard, "tournament_id": tournament_id,
                             **{name: pair[name] for name in (
                                 "shard", "match_id", "match_sha256",
                                 "telemetry_sha256")}}]}))

    def envelope(self, index, **changes):
        live = self.simulation_id is None
        source = self.telemetry[index]
        return {
            "schema_version": 1, "source_type": self.shard, "shard": self.shard,
            "match_id": self.match_id, "tournament_id": self.tournament_id,
            "event_index": index,
            "event_id": f'["{self.shard}","{self.match_id}",{index}]',
            "event_type": source["_T"], "payload": source,
            "event_time": source["_D"], "simulation_id": self.simulation_id,
            "simulation_time": None if live else "2026-12-29T00:00:00Z",
            "playback_speed": None if live else 30,
            "ingestion_time": "2026-12-29T00:00:00Z", **changes}

    def control(self, kind, **changes):
        order = sorted(range(len(self.telemetry)),
                       key=lambda i: (self.telemetry[i]["_D"], i))
        ids = "".join(f'["{self.shard}","{self.match_id}",{i}]\n' for i in order)
        return {
            "schema_version": 1, "control_type": kind,
            "simulation_id": self.simulation_id, "shard": self.shard,
            "match_id": self.match_id,
            "truncated": all(e["_T"] != "LogMatchEnd" for e in self.telemetry),
            "expected_count": len(order), "sent_count": len(order),
            "rejected_count": 0,
            "event_id_sha256": hashlib.sha256(ids.encode()).hexdigest(), **changes}

    def row(self, document, **changes):
        return {
            "topic": "t", "partition": 0, "offset": next(_offset),
            "key": json.dumps([self.simulation_id, self.shard, self.match_id]).encode(),
            "value": json.dumps(document).encode(),
            "headers": [("snapshot_id", self.snapshot_id.encode()),
                        ("revision", self.revision.encode())], **changes}

    def events(self, *indices):
        return [self.row(self.envelope(i))
                for i in indices or range(len(self.telemetry))]

    def controls(self):
        return [self.row(self.control(kind)) for kind in ("MatchEnd", "StreamComplete")]


class LedgerTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.now = 1000.0

    def ledger(self, name="a", mode=SIMULATION, **options):
        ledger = Ledger(self.root / name / "ledger.db", mode,
                        data_root=self.root / "data",
                        manifest_dir=self.root / "manifests",
                        clock=lambda: self.now,
                        **{"grace_s": 10, "timeout_s": 100, **options})
        self.addCleanup(ledger.close)
        return ledger

    def one(self, ledger):
        sessions = ledger.sessions()
        self.assertEqual(len(sessions), 1)
        return sessions[0]

    def reasons(self, ledger):
        return [row["reason"] for row in ledger.rows("quarantine")]

    # AC2

    def test_f009_windows_and_duplicates(self):
        match = Match(self.root)
        ledger = self.ledger()
        counts = ledger.process(match.events() + match.events(2) + match.controls())
        self.assertEqual(counts, {"rows": 8, "accepted": 7, "duplicates": 1,
                                  "quarantined": 0})
        rows = {(row["window_start_s"], row["metric"], row["dimension"]):
                (row["n"], row["value"]) for row in ledger.contributions()}
        self.assertEqual(rows, {
            (0, "events", "LogMatchStart"): (1, None),
            (0, "events", "LogPlayerTakeDamage"): (1, None),
            (60, "events", "LogPlayerTakeDamage"): (1, None),
            (60, "events", "LogPlayerKillV2"): (1, None),
            (60, "events", "LogMatchEnd"): (1, None),
            (0, "hits", "1"): (1, Decimal(10)),
            (60, "hits", "1"): (1, Decimal(10)),
            (60, "kills", "1"): (1, None)})
        session = self.one(ledger)
        self.assertEqual(
            [session[name] for name in ("status", "reason", "truncated", "hits",
                                        "damage", "kills", "alive", "alive_teams")],
            ["complete", None, False, 2, 20, 1, 2, 2])
        self.assertEqual(ledger.runs(), [{
            "simulation_id": SIM, "status": "complete", "matches_expected": 1,
            "matches_seen": 1}])

    def test_window_edges_are_exact_and_a_late_start_moves_them(self):
        telemetry = [event("LogMatchStart", 1), hit(61, A, B, 0), hit(60, A, B, 0),
                     hit(61, A, B, 0)]
        for index, text in ((0, "01.50"), (3, "01.49999999999")):
            minute = telemetry[index]["_D"][:17]
            telemetry[index]["_D"] = minute + text + "Z"
        telemetry[1]["_D"] = telemetry[1]["_D"][:17] + "01.5Z"
        match = Match(self.root, telemetry=telemetry)
        ledger = self.ledger()

        def windows():
            return {row["window_index"]: row["n"] for row in ledger.contributions()
                    if row["dimension"] == "LogPlayerTakeDamage"}

        ledger.process(match.events(1, 2, 3))
        self.assertEqual((windows(), self.one(ledger)["anchor_source"]),
                         ({0: 3}, "first_event"))
        ledger.process(match.events(0))
        self.assertEqual((windows(), self.one(ledger)["anchor_source"]),
                         ({0: 2, 1: 1}, "match_start"))

    def test_years_interleave_and_batches_do_not_matter(self):
        matches = [Match(self.root),
                   Match(self.root, "m2", in_2019(f009()), SIM[:-1] + "2")]
        rows = [row for pair in zip(*(m.events() + m.controls() for m in matches))
                for row in pair]
        whole, single = self.ledger("whole"), self.ledger("single")
        whole.process(rows)
        random.Random(9).shuffle(rows)
        for number, row in enumerate(rows):
            single.process([row], number)
            if number == 5:  # a restart loses the memory only
                single.close()
                single = self.ledger("single")
        self.assertEqual(whole.logical_state(), single.logical_state())
        self.assertEqual([(s["status"], s["event_count"], s["hits"])
                          for s in single.sessions()], [("complete", 5, 2)] * 2)

    def test_quarantine_has_position_and_reason_only(self):
        match = Match(self.root)
        ledger = self.ledger()
        other = {**match.telemetry[1], "damage": 11}
        rows = [*match.events(1), match.row(match.envelope(1, payload=other)),
                match.row({**match.envelope(2), "schema_version": 2}),
                match.row(None, value=b"{"),
                match.row(match.envelope(2), headers=[
                    ("snapshot_id", b"s"), ("revision", b"0" * 64 + b"." + b"0" * 64)])]
        for _ in range(2):
            ledger.process(rows)
        self.assertEqual(self.reasons(ledger), [
            "payload_conflict", "unsupported_schema_version", "invalid_json",
            "revision_conflict"])
        self.assertEqual([row["offset"] for row in ledger.rows("quarantine")],
                         [row["offset"] for row in rows[1:]])
        session = self.one(ledger)
        self.assertEqual((session["event_count"], session["damage"]), (1, 10))

    def test_payload_without_source_type_or_time_is_quarantined(self):  # CR-009-01
        match = Match(self.root)
        ledger = self.ledger()
        ledger.process(match.events() + match.controls())
        before = ledger.logical_state()
        bad = []
        for name in ("_T", "_D"):
            payload = dict(match.telemetry[1])
            del payload[name]
            bad.append(match.row(match.envelope(1, payload=payload)))
        counts = ledger.process(bad)
        self.assertEqual((counts["accepted"], counts["quarantined"]), (0, 2))
        self.assertEqual(
            [(row["topic"], row["partition"], row["offset"], row["reason"])
             for row in ledger.rows("quarantine")],
            [("t", 0, row["offset"], "payload_mismatch") for row in bad])
        self.assertEqual(ledger.logical_state(), before)
        # Alone, they do not create a session either.
        fresh = self.ledger("fresh")
        fresh.process(bad)
        self.assertEqual(fresh.sessions(), [])

    def test_decode_refuses_records_outside_the_contract(self):
        match = Match(self.root)
        good = match.envelope(1)
        missing = dict(good)
        del missing["ingestion_time"]
        cases = [
            (missing, "missing_field"), ([], "invalid_schema"),
            ({**good, "event_index": -1}, "invalid_event_index"),
            ({**good, "event_index": True}, "invalid_event_index"),
            ({**good, "event_id": '["steam","m1",2]'}, "event_id_mismatch"),
            ({**good, "match_id": "../m1"}, "invalid_match_key"),
            ({**good, "match_id": "m2"}, "key_mismatch"),
            ({**good, "source_type": "tournament"}, "invalid_source"),
            ({**good, "source_type": "tournament", "tournament_id": "cup1"},
             "invalid_source"),
            ({**good, "event_type": "\ud800"}, "invalid_event_type"),
            ({**good, "event_time": "2026-12-01T00:01:00"}, "invalid_event_time"),
            ({**good, "event_time": "2026-12-01T00:01:01Z"}, "payload_mismatch"),
            ({**good, "payload": "x"}, "invalid_payload"),
            ({**good, "playback_speed": 0}, "invalid_simulation"),
            ({**good, "simulation_id": None}, "wrong_path"),
            (match.control("Other"), "invalid_control"),
            (match.control("MatchEnd", sent_count=None), "invalid_control"),
        ]
        for value, reason in cases:
            with self.subTest(reason), self.assertRaises(Invalid) as caught:
                row = match.row(value)
                decode(SIMULATION, row["key"], row["value"], row["headers"])
            self.assertEqual(caught.exception.reason, reason)
        row = match.row(good)
        for headers in (None, row["headers"][:1], row["headers"] * 2):
            with self.assertRaisesRegex(Invalid, "invalid_header"):
                decode(SIMULATION, row["key"], row["value"], headers)
        with self.assertRaisesRegex(Invalid, "wrong_path"):
            decode(INCREMENTAL, row["key"], row["value"], row["headers"])

    # AC1

    def test_source_must_agree_with_the_manifest(self):  # CR-009-02
        steam = Match(self.root)
        cup = Match(self.root, "m2", simulation_id=SIM[:-1] + "2", tournament_id="cup1")
        wrong = [
            steam.row(steam.envelope(0, source_type="tournament", tournament_id="cup1")),
            cup.row(cup.envelope(0, tournament_id="cup2"))]
        ledger = self.ledger()
        ledger.process(wrong)
        self.assertEqual(self.reasons(ledger), ["invalid_source", "source_conflict"])
        self.assertEqual(ledger.sessions(), [])
        # Controls have no source, so the first event is still checked after them.
        ledger.process(cup.controls())
        ledger.process([cup.row(cup.envelope(0, tournament_id="cup2"))])
        ledger.process(steam.events() + steam.controls() + cup.events())
        self.assertEqual(
            [(s["source_type"], s["tournament_id"], s["status"], s["event_count"])
             for s in ledger.sessions()],
            [("steam", None, "complete", 5), ("tournament", "cup1", "complete", 5)])
        self.assertEqual(self.reasons(ledger),
                         ["invalid_source", "source_conflict", "source_conflict"])

    def test_source_without_evidence_is_unknown(self):  # CR-009-02
        def source(ledger):
            session = self.one(ledger)
            return [session[name] for name in (
                "source_type", "tournament_id", "event_count", "alive", "alive_reason")]

        cup = Match(self.root, tournament_id="cup1", manifest=False)
        ledger = self.ledger()
        ledger.process(cup.events(0))
        self.assertEqual(source(ledger),
                         ["unknown", None, 1, None, "manifest_unavailable"])
        # An unverified claim does not lock the session for another one.
        ledger.process([cup.row(cup.envelope(1, tournament_id="cup2"))])
        ledger.process(cup.events(2, 3, 4) + cup.controls())
        self.assertEqual(source(ledger),
                         ["unknown", None, 5, None, "manifest_unavailable"])
        self.assertEqual(self.one(ledger)["status"], "complete")
        self.assertEqual(self.reasons(ledger), [])

        # A later record with a readable manifest is evidence, and then it binds.
        proven = Match(self.root, tournament_id="cup1")
        path = self.root / f"manifests/{proven.snapshot_id}.json"
        manifest = json.loads(path.read_bytes())
        manifest["snapshot_id"] = proven.snapshot_id = "snap-late"
        (self.root / "manifests/snap-late.json").write_text(json.dumps(manifest))
        ledger.process(proven.events(0))
        self.assertEqual(source(ledger)[:3], ["tournament", "cup1", 5])
        ledger.process([cup.row(cup.envelope(1, tournament_id="cup2"))])
        self.assertEqual(self.reasons(ledger), ["source_conflict"])
        self.assertEqual(source(ledger)[:3], ["tournament", "cup1", 5])

        steam = Match(self.root, "m2", manifest=False)
        other = self.ledger("steam")
        other.process(steam.events(0))
        self.assertEqual(source(other)[:3], ["unknown", None, 1])

    def test_revision_must_agree_with_the_manifest(self):  # CR-009-03
        match = Match(self.root)
        wrong = Match(self.root)
        wrong.revision = "0" * 64 + "." + "1" * 64
        rows = wrong.events() + wrong.controls()
        ledger = self.ledger()
        self.assertEqual(ledger.process(rows)["quarantined"], 7)
        self.assertEqual(self.reasons(ledger), ["revision_conflict"] * 7)
        self.assertEqual((ledger.sessions(), ledger.runs()), ([], []))
        # The wrong records came first and must not lock the session.
        ledger.process(match.events() + match.controls())
        session = self.one(ledger)
        self.assertEqual((session["revision"], session["status"], session["hits"]),
                         (match.revision, "complete", 2))
        self.assertEqual(ledger.runs()[0]["status"], "complete")
        live = self.ledger("live", INCREMENTAL)
        wrong.simulation_id = None
        live.process(wrong.events(0))
        self.assertEqual((self.reasons(live), live.sessions()),
                         (["revision_conflict"], []))

    def test_run_needs_the_pinned_revision_of_every_match(self):  # CR-009-03
        first, second = Match(self.root), Match(self.root, "m2")
        path = self.root / f"manifests/{first.snapshot_id}.json"
        manifest = json.loads(path.read_bytes())
        manifest["matches"] += json.loads(
            (self.root / f"manifests/{second.snapshot_id}.json").read_bytes())["matches"]
        path.write_text(json.dumps(manifest))
        # Nothing contradicts the revision of m2 if its own manifest is missing.
        second.snapshot_id = "snap-missing"
        second.revision = "0" * 64 + "." + "1" * 64
        ledger = self.ledger()
        ledger.process(first.events() + first.controls())
        ledger.process(second.events() + second.controls())
        self.assertEqual([s["status"] for s in ledger.sessions()], ["complete"] * 2)
        self.assertEqual(ledger.runs()[0]["status"], "incomplete")

    def test_without_roster_events_count_and_alive_is_unknown(self):
        cases = [
            ("m1", {"manifest": False}, "manifest_unavailable"),
            ("m2", {"document": match_document("m2", teams=())}, "roster_invalid"),
        ]
        for match_id, options, reason in cases:
            with self.subTest(reason):
                match = Match(self.root, match_id, **options)
                ledger = self.ledger(match_id)
                ledger.process(match.events() + match.controls())
                session = self.one(ledger)
                self.assertEqual(
                    [session[name] for name in ("status", "event_count", "hits",
                                                "damage", "kills", "alive",
                                                "alive_teams", "alive_reason")],
                    ["complete", 5, None, None, None, None, None, reason])
                self.assertEqual({row["metric"] for row in ledger.contributions()},
                                 {"events"})

    def test_metadata_is_loaded_once_per_revision(self):
        match = Match(self.root)
        with self.ledger() as ledger:
            ledger.process(match.events(0, 1))
        (self.root / f"manifests/{match.snapshot_id}.json").unlink()
        (self.root / "data/bronze/matches/steam/m1.json").unlink()
        ledger = self.ledger()
        ledger.process(match.events(2, 3))
        self.assertEqual((self.one(ledger)["hits"], self.one(ledger)["alive"]), (2, 2))

    def test_missing_metadata_stays_in_its_session(self):  # CR-009-04
        names = ("status", "event_count", "hits", "damage", "kills", "alive",
                 "map", "metadata_reason")

        def found(ledger):
            return [[session[name] for name in names] for session in ledger.sessions()]

        def unknown(reason):
            return ["complete", 5, None, None, None, None, "unknown", reason]

        known = ["complete", 5, 2, 20, 1, 2, "Example", None]
        lost = Match(self.root)
        lost.snapshot_id = "snap-missing"
        valid = Match(self.root, simulation_id=SIM[:-1] + "2")
        self.assertEqual(lost.revision, valid.revision)
        batches = [match.events() + match.controls() for match in (lost, valid)]
        states = []
        for name, order in (("lost first", batches), ("valid first", batches[::-1])):
            with self.subTest(name):
                with self.ledger(name) as ledger:
                    ledger.process(order[0])
                ledger = self.ledger(name)  # the cache survives a restart
                ledger.process(order[1])
                self.assertEqual(found(ledger),
                                 [unknown("manifest_unavailable"), known])
                states.append(ledger.logical_state())
        self.assertEqual(states[0], states[1])

        # The same holds if the manifest is readable but Bronze is not complete.
        path = self.root / "data/bronze/matches/steam/m1.json"
        document = path.read_bytes()
        path.unlink()
        lost.snapshot_id = valid.snapshot_id
        ledger = self.ledger("bronze")
        ledger.process(lost.events() + lost.controls())
        path.write_bytes(document)
        ledger.process(batches[1])
        self.assertEqual(found(ledger), [unknown("match_missing"), known])

    def test_alive_is_unknown_when_a_revival_cannot_be_excluded(self):
        kill = event("LogPlayerKillV2", 70, killer=person(A), victim=person(B))
        stranger = event("LogPlayerKillV2", 70, killer=person(A), victim=person(C, 0, "x"))
        for name, telemetry, options, reason in (
                ("m1", [kill, kill], {}, "died_twice"),
                ("m2", [stranger], {}, "unlinked_victim"),
                ("m3", [kill], {"revival_rule": None}, "revival_rule_unknown")):
            ledger = self.ledger(name, **options)
            ledger.process(Match(self.root, name, telemetry).events())
            session = self.one(ledger)
            self.assertEqual((session["alive"], session["alive_reason"]), (None, reason))

    def test_path_a_keeps_revisions_apart(self):
        first = Match(self.root, simulation_id=None)
        ledger = self.ledger(mode=INCREMENTAL)
        ledger.process(first.events() + first.controls())
        second = Match(self.root, telemetry=f009()[:3], simulation_id=None)
        second.snapshot_id = "snap-new"
        ledger.process(second.events() + first.events())
        self.assertEqual({s["revision"]: (s["status"], s["event_count"])
                          for s in ledger.sessions()},
                         {first.revision: ("complete", 5), second.revision: ("open", 3)})
        self.assertEqual(ledger.runs(), [])

    # AC3

    def test_a_failed_batch_leaves_nothing_behind(self):
        match = Match(self.root)
        ledger = self.ledger()
        ledger.process(match.events(0, 1))
        before = ledger.logical_state()
        # The batch log is written last, after events and contributions.
        ledger._db.execute("CREATE TRIGGER stop BEFORE INSERT ON batches "
                           "BEGIN SELECT RAISE(ABORT, 'stop'); END")
        with self.assertRaisesRegex(Exception, "stop"):
            ledger.process(match.events(2))
        ledger._db.execute("DROP TRIGGER stop")
        self.assertEqual(ledger.logical_state(), before)
        ledger.process(match.events())
        self.assertEqual(self.one(ledger)["event_count"], 5)

    def test_ledger_has_one_writer_and_one_identity(self):
        with self.ledger():
            with self.assertRaisesRegex(StreamError, "another writer"):
                self.ledger()
        with self.assertRaisesRegex(StreamError, "new generation"):
            self.ledger(mode=INCREMENTAL)
        with self.ledger() as ledger:  # CR-009-04: identity before the layout number
            ledger._db.execute("UPDATE meta SET value = ?", (
                '[1,"stream_v1","simulation",60,"no_revival_v1"]',))
        with self.assertRaisesRegex(StreamError, "new generation"):
            self.ledger()

    # AC4

    def test_grace_releases_memory(self):
        match = Match(self.root)
        ledger = self.ledger()
        ledger.process(match.events() + match.controls())
        self.now += 9
        ledger.sweep()
        self.assertEqual(ledger.active_sessions, 1)
        self.now += 1
        ledger.sweep()
        self.assertEqual(ledger.active_sessions, 0)
        self.assertEqual(ledger.process(match.events(1))["duplicates"], 1)
        session = self.one(ledger)
        self.assertEqual((session["status"], session["version"]), ("complete", 1))

    def test_late_event_after_release_makes_a_new_version(self):
        match = Match(self.root)
        ledger = self.ledger()
        ledger.process(match.events(0, 1, 3, 4) + match.controls())
        self.assertEqual((self.one(ledger)["status"], self.one(ledger)["reason"]),
                         ("open", "count_mismatch"))
        self.now += 100
        ledger.sweep()
        session = self.one(ledger)
        self.assertEqual((session["status"], session["hits"], ledger.active_sessions),
                         ("incomplete", 1, 0))
        ledger.process(match.events(2))
        session = self.one(ledger)
        self.assertEqual((session["status"], session["version"], session["hits"],
                          ledger.active_sessions), ("complete", 2, 2, 0))
        self.assertEqual([(row["event_index"], row["version"])
                          for row in ledger.corrections()], [(2, 2)])
        straight = self.ledger("straight")
        straight.process(match.events() + match.controls())
        self.assertEqual(ledger.logical_state(), straight.logical_state())

    def test_lost_control_or_end_is_incomplete(self):
        match = Match(self.root)
        cut = Match(self.root, "m2", f009()[:4])
        for name, rows, reason, truncated, status in (
                ("none", match.events(), "missing_MatchEnd", False, "incomplete"),
                ("one", match.events() + match.controls()[:1],
                 "missing_StreamComplete", False, "incomplete"),
                ("digest", match.events() + [
                    match.row(match.control(kind, event_id_sha256="0" * 64))
                    for kind in ("MatchEnd", "StreamComplete")],
                 "digest_mismatch", False, "incomplete"),
                ("cut", cut.events(), "missing_MatchEnd", True, "incomplete"),
                ("no end", cut.events() + cut.controls(), None, True, "complete")):
            with self.subTest(name):
                ledger = self.ledger(name)
                ledger.process(rows)
                self.now += 100
                ledger.sweep()
                session = self.one(ledger)
                self.assertEqual((session["status"], session["reason"],
                                  session["truncated"], ledger.active_sessions),
                                 (status, reason, truncated, 0))
                self.assertEqual(ledger.runs()[0]["status"], status)

    def test_lag_and_backlog(self):
        match = Match(self.root)
        ledger = self.ledger()
        ledger.process(match.events(0, 1, 2), 7)
        self.assertEqual([(row["seq"], row["backlog"])
                          for row in ledger.rows("batch_offsets")], [(1, 3)])
        self.assertEqual(ledger.rows("batches")[0]["batch_id"], 7)
        progress = {"runId": "r", "batchId": 7, "sources": [{
            "endOffset": {"t": {"0": 3, "1": 0}}, "latestOffset": '{"t":{"0":8,"1":0}}'}]}
        ledger.record_progress([progress, {**progress, "sources": [
            {"endOffset": None, "latestOffset": None}]}])
        self.assertEqual([(row["partition"], row["lag"]) for row in ledger.rows("lag")],
                         [(0, 5), (1, 0)])

    def test_config(self):
        paths = {"bootstrap": "h:1", "state_root": self.root, "data_root": self.root,
                 "manifest_dir": self.root}
        for changes in ({"mode": "x"}, {"generation": "../g"},
                        {"max_offsets_per_trigger": 0}, {"poll_s": 0}):
            with self.subTest(changes), self.assertRaises(ValueError):
                StreamConfig(**{"mode": SIMULATION, **paths, **changes})
        (self.root / ".git").mkdir()
        with self.assertRaisesRegex(ValueError, "Git"):
            open_ledger(StreamConfig(SIMULATION, **paths))
        compose = (ROOT / "infra/compose/kafka.yaml").read_text()
        for topic in TOPICS.values():
            self.assertIn(topic, compose)


class KafkaTest(unittest.TestCase):
    """Go publishes, the broker restarts and Spark reads. Everything runs once."""

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.root = Path(temporary.name)
        cls.data, cls.manifests = cls.root / "data", cls.root / "manifests"
        cls.manifests.mkdir()
        cls.kafka = os.environ["WWDM_KAFKA"]
        cls.telemetry = f009()
        put_pair(cls.data, "m1", "steam", cls.telemetry)
        put_pair(cls.data, "m2", "steam", in_2019(cls.telemetry),
                 match_document("m2", teams=()))

        cls.binary = cls.root / "publisher"
        subprocess.run(["go", "build", "-buildvcs=false", "-o", cls.binary,
                        "./internal/simulator/publisher"],
                       cwd=ROOT, check=True, timeout=600)
        cls.create_topics()
        # Two historical years are replayed at the same time.
        cls.replays = [cls.finish(process) for process in [
            cls.publish("simulation", name, "--speed", "30", "--queue", "2")
            for name in ("m1", "m2")]]
        cls.copies = cls.inject()
        # Path A starts while the broker is down and must retry until it is back.
        cls.stop_broker()
        waiting = cls.publish("incremental", "m1", "--attempts", "40")
        time.sleep(1)
        cls.start_broker()
        cls.live = cls.finish(waiting)

        cls.spark = SparkSession.builder.master("local[2]") \
            .appName("wwdm-stream-test") \
            .config("spark.ui.showConsoleProgress", "false").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.results = {}
        run_stream(cls.spark, cls.config(SIMULATION, "straight"))
        run_stream(cls.spark, cls.config(INCREMENTAL, "straight"))
        for mode in (SIMULATION, INCREMENTAL):
            with open_ledger(cls.config(mode, "straight")) as ledger:
                cls.results[mode] = {
                    "state": ledger.logical_state(), "sessions": ledger.sessions(),
                    "runs": ledger.runs(),
                    **{name: ledger.rows(name) for name in (
                        "quarantine", "batches", "batch_offsets", "lag")}}

    @classmethod
    def config(cls, mode, generation):
        return StreamConfig(
            mode, cls.kafka, cls.root / "state", cls.data, cls.manifests,
            generation=generation, max_offsets_per_trigger=5, poll_s=0.5)

    @classmethod
    def create_topics(cls):
        from kafka.admin import KafkaAdminClient, NewTopic

        admin = KafkaAdminClient(bootstrap_servers=cls.kafka)
        try:
            admin.create_topics([
                NewTopic(name=topic, num_partitions=3, replication_factor=1)
                for topic in TOPICS.values()])
        finally:
            admin.close()

    @classmethod
    def publish(cls, mode, match_id, *extra):
        return subprocess.Popen(
            [cls.binary, "--mode", mode, "--match-id", match_id, "--data-dir",
             cls.data, "--manifest-dir", cls.manifests, "--broker", cls.kafka,
             *extra], stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    @staticmethod
    def finish(process):
        try:
            stdout, stderr = process.communicate(timeout=240)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()
            raise
        if process.returncode:
            raise AssertionError(stderr.decode())
        return json.loads(stdout)

    @classmethod
    def read(cls, topic, count):
        from kafka import KafkaConsumer

        consumer = KafkaConsumer(
            topic, bootstrap_servers=cls.kafka, auto_offset_reset="earliest",
            enable_auto_commit=False, consumer_timeout_ms=30000)
        try:
            return list(itertools.islice(consumer, count))
        finally:
            consumer.close()

    @classmethod
    def inject(cls):
        """Send the events of m1 again in another order, and one bad record."""
        from kafka import KafkaProducer

        cls.sent = cls.read(TOPICS[SIMULATION], 14)
        copies = [message for message in cls.sent
                  if b'"m1"' in message.key and b"control_type" not in message.value]
        random.Random(9).shuffle(copies)
        producer = KafkaProducer(bootstrap_servers=cls.kafka, acks="all")
        try:
            for message in copies:
                producer.send(message.topic, message.value, message.key,
                              list(message.headers)).get(timeout=30)
            bad = copies[0]
            producer.send(bad.topic, b'{"schema_version":2}', bad.key,
                          list(bad.headers)).get(timeout=30)
        finally:
            producer.close()
        return len(copies)

    @staticmethod
    def stop_broker():
        pid = int(os.environ["WWDM_KAFKA_PID"])
        os.kill(pid, signal.SIGTERM)
        for _ in range(240):
            if os.waitpid(pid, os.WNOHANG)[0]:
                return
            time.sleep(0.25)
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)

    @classmethod
    def start_broker(cls):
        log = open(cls.root / "broker.log", "w")
        cls.addClassCleanup(log.close)
        cls.broker = subprocess.Popen(
            [Path(os.environ["KAFKA_HOME"]) / "bin/kafka-server-start.sh",
             os.environ["WWDM_KAFKA_CONFIG"]], stdout=log, stderr=log)
        os.environ["WWDM_KAFKA_PID"] = str(cls.broker.pid)
        host, port = cls.kafka.split(":")
        for _ in range(240):
            try:
                socket.create_connection((host, int(port)), timeout=1).close()
                return
            except OSError:
                time.sleep(0.5)
        raise AssertionError("the broker did not start")

    def test_records_in_the_broker(self):
        for report in (*self.replays, self.live):
            self.assertEqual((report["status"], report["sent_count"],
                              report["controls_sent"]),
                             ("complete", 5, ["MatchEnd", "StreamComplete"]))
        for replay in self.replays:
            self.assertLessEqual(replay["max_queued"], 2)
            key = json.dumps([replay["simulation_id"], "steam", replay["match_id"]],
                             separators=(",", ":")).encode()
            messages = [m for m in self.sent if m.key == key]
            self.assertEqual(len({m.partition for m in messages}), 1)
            values = [json.loads(m.value) for m in messages]
            self.assertEqual([v.get("event_index", v.get("control_type"))
                              for v in values],
                             [0, 2, 1, 3, 4, "MatchEnd", "StreamComplete"])
            for message in messages:
                self.assertEqual(dict(message.headers), {
                    "snapshot_id": replay["snapshot_id"].encode(),
                    "revision": replay["revision"].encode()})
        live = self.read(TOPICS[INCREMENTAL], 7)
        self.assertEqual({m.key for m in live}, {b'[null,"steam","m1"]'})
        self.assertTrue(all(json.loads(m.value)["simulation_id"] is None for m in live))

    def test_totals_of_both_paths(self):
        found = self.results[SIMULATION]
        sessions = {row["match_id"]: row for row in found["sessions"]}
        valid = [row for row in normalize(self.telemetry).tables["events"]
                 if row["valid_for_combat"]]
        self.assertEqual(sessions["m1"]["hits"], len(valid))
        self.assertEqual(sessions["m1"]["damage"], sum(row["damage"] for row in valid))
        self.assertEqual((sessions["m1"]["alive"], sessions["m1"]["event_count"]), (2, 5))
        self.assertEqual((sessions["m2"]["alive"], sessions["m2"]["event_count"]),
                         (None, 5))
        self.assertEqual({row["status"] for row in found["runs"]}, {"complete"})
        self.assertEqual([row["reason"] for row in found["quarantine"]],
                         ["unsupported_schema_version"])
        live, = self.results[INCREMENTAL]["sessions"]
        for name in ("status", "event_count", "hits", "damage", "kills", "alive"):
            self.assertEqual(live[name], sessions["m1"][name], name)
        self.assertEqual(live["simulation_id"], "")

    def test_lag_and_backlog_are_recorded(self):
        found = self.results[SIMULATION]
        total = 14 + self.copies + 1
        self.assertEqual(sum(row["rows"] for row in found["batches"]), total)
        self.assertEqual(sum(row["backlog"] for row in found["batch_offsets"]), total)
        self.assertGreater(len(found["batches"]), 1)
        self.assertEqual(sum(row["duplicates"] for row in found["batches"]), self.copies)
        lag = {}
        for row in found["lag"]:
            lag[row["batch_id"]] = lag.get(row["batch_id"], 0) + row["lag"]
        self.assertGreater(lag[min(lag)], 0)
        self.assertEqual(lag[max(lag)], 0)
        print("EVIDENCE", json.dumps({
            "rows": total, "batches": len(found["batches"]),
            "lag_by_batch": [lag[key] for key in sorted(lag)],
            "max_backlog": max(row["rows"] for row in found["batches"])}), flush=True)

    def test_stop_after_the_write_and_before_the_checkpoint(self):
        from pyspark.errors import StreamingQueryException

        def stop(batch_id):
            if batch_id == 1:
                raise RuntimeError("stopped before the checkpoint")

        config = self.config(SIMULATION, "stopped")
        with self.assertRaises(StreamingQueryException):
            run_stream(self.spark, config, after_write=stop)
        run_stream(self.spark, config)
        with open_ledger(config) as ledger:
            state, batches = ledger.logical_state(), ledger.rows("batches")
        self.assertEqual(state, self.results[SIMULATION]["state"])
        repeated = [row for row in batches if row["batch_id"] == 1]
        self.assertEqual(len(repeated), 2)
        self.assertEqual(repeated[0]["rows"], repeated[1]["rows"])
        self.assertEqual(repeated[1]["accepted"], 0)


if __name__ == "__main__":
    unittest.main()
