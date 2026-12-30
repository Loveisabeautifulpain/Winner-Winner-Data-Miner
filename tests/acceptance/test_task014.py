"""Independent acceptance QA suite for WWDM TASK-014 (offline synthetic fixtures only).

Expected outcomes are derived independently from tasks/TASK-014.md,
docs/testing/test-strategy.md, docs/testing/fixtures.md (F007-F014, S01-S15),
docs/architecture/streaming.md, docs/architecture/data-model.md, and
docs/product/analytics.md.

Uses one Spark local[2] session (console progress disabled), real Kafka KRaft on
WWDM_KAFKA (with broker stop/restart via WWDM_KAFKA_PID, WWDM_KAFKA_CONFIG, KAFKA_HOME),
Go publisher via subprocess, disposable PostgreSQL databases on WWDM_PG_DSN, and temp
directories. Real snapshots and live collector calls are NOT RUN.
"""

import json
import os
import tempfile
import time
import unittest
import uuid
from collections import namedtuple
from decimal import Decimal
from functools import partial
from pathlib import Path
from types import SimpleNamespace

from kafka import KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from psycopg import conninfo, sql
from pyspark.errors import StreamingQueryException
from pyspark.sql import SparkSession

from apps.dashboard import Filters, history, overview, read_snapshot
from apps.dashboard.live import load_live
from benchmarks import dataset, f014, flow, host, jobs, kafka_io, reconcile, repeat
from benchmarks.repeat import (
    BenchmarkError,
    bottleneck,
    compare,
    digest_of,
    load_results,
    not_run,
    save_results,
)
from pipelines.episodes import detect_snapshot
from pipelines.episodes.test_episodes import of_pair, outcome
from pipelines.normalize import SCHEMAS, normalize_snapshot, read_table
from pipelines.normalize.test_normalize import event, hit, match_document, put_pair
from pipelines.spark import compare_storage, read_batch_table, run_batch
from pipelines.spark.episodes import compare_reference, run_episodes
from pipelines.spark.lake import versions
from pipelines.stream import (
    INCREMENTAL,
    SIMULATION,
    TOPICS,
    StreamConfig,
    open_ledger,
    run_stream,
)
from services.serving import (
    canonical_state,
    connect,
    current,
    fetch,
    install,
    load_batch,
    publish_recent,
    publish_snapshot,
    read_ledger,
    write_sessions,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
SILVER_TABLES = ("matches", "participants", "events", "kill_events", "rejects")
REPLAYS = {"f007": 30, "f008": 5, "f009": 30, "f009old": 30, "f010": 30, "f012": 30}
F009_MATCHES = ("f009", "f009old")
ROUNDS = 2
SPEEDS = (1, 5, 10, 30)
QA_COPIES = 3
PARTITIONS = (1, 3)


def _facts(events, hits=0, kills=0, damage=0, rejected=0):
    return {
        "input": events + rejected,
        "events": events,
        "rejected": rejected,
        "hits": hits,
        "kills": kills,
        "damage": Decimal(damage),
    }


# Independently hand-derived oracles from docs/testing/fixtures.md (F007-F014, S01-S15).
QA_F013_ORACLE = {
    "S01": (_facts(4, 3, damage=30), [("candidate", "NEAR_ENTRY", "3", 60.0, [0, 1, 2])]),
    "S02": (_facts(4, 2, damage=20), [("negative", "NO_ENTRY", None, None, [0, 1])]),
    "S03": (_facts(4, 3, damage=30), [("negative", "NO_ENTRY", None, None, [0, 1])]),
    "S04": (_facts(4, 3, damage=30), [("candidate", "NEAR_ENTRY", "3", 100.0, [0, 1, 2])]),
    "S05": (_facts(4, 3, damage=30), [("negative", "DISTANT_ONLY", "3", 101.0, [0, 1, 2])]),
    "S06": (_facts(4, 3, damage=30), [("ambiguous", "EARLY_OR_TIED", "3", None, [0, 2, 1])]),
    "S07": (_facts(4, 3, damage=30), [("ambiguous", "EARLY_OR_TIED", "3", None, [0, 1, 2])]),
    "S08": (_facts(4, 3, damage=30), [("ambiguous", "MISSING_LOCATION", "3", None, [0, 1, 2])]),
    "S09": (_facts(5, 4, damage=40), [("candidate", "NEAR_ENTRY", "3", 20.0, [0, 1, 2])]),
    "S10": (_facts(3, 2, damage=20), [("ambiguous", "TRUNCATED", None, None, [0, 1])]),
    "S11": (
        _facts(5, 4, damage=40),
        [
            ("negative", "NO_ENTRY", None, None, [0, 1]),
            ("negative", "NO_ENTRY", None, None, [3]),
        ],
    ),
    "S12": (_facts(5, 2, damage=20), [("negative", "NO_ENTRY", None, None, [0, 1])]),
    "S13": (_facts(4, 3, damage=30), [("negative", "NO_ENTRY", None, None, [0, 1])]),
    "S14": (_facts(4, 3, damage=30), [("candidate", "NEAR_ENTRY", "3", 60.0, [1, 2, 0])]),
    "S15": (_facts(5, 4, damage=40), [("candidate", "NEAR_ENTRY", "4", 2.0, [0, 1, 3])]),
    "TIE1": (_facts(5, 4, damage=40), [("candidate", "NEAR_ENTRY", "3", 60.0, [0, 1, 2])]),
    "TIE2": (_facts(5, 4, damage=40), [("candidate", "NEAR_ENTRY", "4", 10.0, [0, 1, 2])]),
}

QA_EXPECTED_S1 = {
    ("steam", "f007"): _facts(1, 1, damage=10),
    ("kakao", "f007"): _facts(1, 1, damage=20),
    ("steam", "f008"): _facts(3, 3, damage=30, rejected=1),
    ("steam", "f009"): _facts(5, 2, 1, 20),
    ("steam", "f009old"): _facts(5, 2, 1, 20),
    ("steam", "f011a"): _facts(1),
    ("steam", "f011b"): _facts(1),
    ("kakao", "f011c"): _facts(1),
    ("steam", "f012"): _facts(4, 0, 1),
    ("steam", "f012before"): _facts(4, 1, damage=5),
    ("steam", "f012after"): _facts(4, 1, damage=50),
    ("steam", "pace"): _facts(7, 5, damage=50),
    **{("steam", name): facts for name, (facts, _) in QA_F013_ORACLE.items()},
}

QA_LATE_KEY = ("steam", "f010")
QA_F009_WINDOW_ORACLE = [
    {"events": 2, "hits": 1, "kills": 0, "damage": Decimal(10)},
    {"events": 3, "hits": 1, "kills": 1, "damage": Decimal(10)},
]
QA_F011_FILTERED_ORACLE = {
    "MapOne": {
        "matches": [1, 1],
        "damage": Decimal(10),
        "players": 2,
        "missing_key": 0,
        "empty": False,
    },
    "MapTwo": {
        "matches": [1, 1],
        "damage": Decimal(20),
        "players": 2,
        "missing_key": 0,
        "empty": False,
    },
    "MapMissing": {
        "matches": [0, 0],
        "damage": None,
        "players": None,
        "missing_key": None,
        "empty": True,
    },
    "MapPlayers": {
        "matches": [3, 3],
        "damage": None,
        "players": 2,
        "missing_key": 1,
        "empty": False,
    },
}


class _QAInterrupted(Exception):
    pass


def _interrupt(*_):
    raise _QAInterrupted


def _evidence(topic, **values):
    print(
        "\nEVIDENCE "
        + json.dumps({"qa": "TASK-014", "topic": topic, **values}, default=str, separators=(",", ":")),
        flush=True,
    )


def _ensure_topics(bootstrap, partitions):
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        for topic, count in partitions.items():
            try:
                admin.create_topics(
                    [NewTopic(name=topic, num_partitions=count, replication_factor=1)]
                )
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()


def _topic_partition_count(bootstrap, topic, timeout_s=30):
    deadline = time.monotonic() + timeout_s
    consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    try:
        parts = consumer.partitions_for_topic(topic)
        while not parts:
            if time.monotonic() > deadline:
                raise BenchmarkError(f"topic {topic} has no metadata")
            time.sleep(0.2)
            parts = consumer.partitions_for_topic(topic)
        return len(parts)
    finally:
        consumer.close()


class Task014TargetedContractTest(unittest.TestCase):
    """Targeted negative, boundary, counterexample, and report contract checks (no services)."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_cr014_01_wall_time_and_control_exclusion_oracles(self):
        start, end = "2026-12-01T00:00:00Z", "2026-12-01T00:00:06Z"
        # Independent CR-014-01 oracle: 4 events / 1.7s wall time = 2.352941... (~2.353 event/s).
        report = {
            "status": "complete",
            "playback_speed": 5,
            "sent_count": 4,
            "elapsed_seconds": 1.7,
        }
        got = flow.replay_time(report, start, end)
        self.assertAlmostEqual(got["scheduled_s"], 1.2, places=6)
        self.assertAlmostEqual(got["delivery_s"], 0.5, places=6)
        self.assertAlmostEqual(got["ack_per_s"], 4 / 1.7, places=6)
        self.assertAlmostEqual(got["ack_per_s"], 2.353, places=3)
        # Counterexample: delivery_s (0.5s -> 8.0/s) must never be used as denominator.
        self.assertNotAlmostEqual(got["ack_per_s"], 4 / 0.5, places=1)

        msg = namedtuple("Message", "key value")
        records = [
            msg(b"k1", json.dumps({"event_id": f"e{i}"}).encode()) for i in range(4)
        ] + [
            msg(b"k1", json.dumps({"control_type": c}).encode())
            for c in ("MatchEnd", "StreamComplete")
        ]
        counts = flow.count_deliveries(records)
        self.assertEqual(
            counts,
            {"records": 6, "controls": 2, "events": 4, "distinct_events": 4},
        )
        rates = flow.throughput(counts, [1.7])
        self.assertAlmostEqual(rates["events_per_s"][0], 4 / 1.7, places=6)
        self.assertAlmostEqual(rates["records_per_s"][0], 6 / 1.7, places=6)
        self.assertLess(rates["events_per_s"][0], rates["records_per_s"][0])

        # Negative inputs.
        with self.assertRaises(BenchmarkError):
            flow.replay_time({**report, "status": "incomplete"}, start, end)
        with self.assertRaises(ValueError):
            flow.replay_time(report, end, start)
        with self.assertRaises(BenchmarkError):
            flow.count_deliveries([msg(b"k1", b'{"unexpected":1}')])
        for bad_s in ([], [0], [-0.5]):
            with self.subTest(bad_s), self.assertRaises(ValueError):
                flow.throughput(counts, bad_s)

    def test_cr014_02_session_isolation_counterexample(self):
        base = {"shard": "steam", "match_id": "f010"}
        sessions = [
            {**base, "simulation_id": "sim-1", "event_count": 3, "hits": 1, "kills": 0, "damage": 15},
            {**base, "simulation_id": "sim-2", "event_count": 3, "hits": 1, "kills": 0, "damage": 15},
        ]
        with self.assertRaises(BenchmarkError):
            reconcile.session_facts(sessions, by_session=False)
        by_sim = reconcile.session_facts(sessions, by_session=True)
        self.assertEqual(set(by_sim), {("sim-1", "steam", "f010"), ("sim-2", "steam", "f010")})
        # Counterexample: damage drift in only replay 2 must be caught.
        drifted = {
            **by_sim,
            ("sim-2", "steam", "f010"): {**by_sim[("sim-2", "steam", "f010")], "damage": Decimal(20)},
        }
        diff = reconcile.reconcile({"oracle": by_sim, "drifted": drifted})
        self.assertFalse(diff["equal"])
        self.assertEqual(
            diff["differences"],
            [("drifted", ("sim-2", "steam", "f010"), "damage", Decimal(15), Decimal(20))],
        )

    def test_cr014_04_f009_window_counterexamples(self):
        # Verify implementation oracle matches independent hand-derived oracle.
        self.assertEqual(f014.window_oracle(), QA_F009_WINDOW_ORACLE)
        sim_key = ("sim-f009", "steam", "f009")
        oracle = {(*sim_key, idx): facts for idx, facts in enumerate(QA_F009_WINDOW_ORACLE)}

        # Independent counterexample 1: [2, 0] hits has the SAME session total (2 hits, 20 damage)
        # as [1, 1], so session-level reconciliation would miss it, but window-level catches it.
        wrong_2_0_rows = [
            {
                "simulation_id": "sim-f009",
                "shard": "steam",
                "match_id": "f009",
                "window_index": 0,
                "events": 3,
                "hits": 2,
                "kills": 0,
                "damage": Decimal(20),
            },
            {
                "simulation_id": "sim-f009",
                "shard": "steam",
                "match_id": "f009",
                "window_index": 1,
                "events": 2,
                "hits": 0,
                "kills": 1,
                "damage": Decimal(0),
            },
        ]
        wrong_2_0 = reconcile.window_facts(wrong_2_0_rows)
        self.assertEqual(reconcile.totals(wrong_2_0), reconcile.totals(oracle))
        res = reconcile.reconcile({"oracle": oracle, "wrong_2_0": wrong_2_0})
        self.assertFalse(res["equal"])
        diff_fields = {(k[-1], field, exp, act) for _, k, field, exp, act in res["differences"]}
        self.assertIn((0, "hits", 1, 2), diff_fields)
        self.assertIn((1, "hits", 1, 0), diff_fields)
        self.assertIn((0, "damage", Decimal(10), Decimal(20)), diff_fields)
        self.assertIn((1, "damage", Decimal(10), Decimal(0)), diff_fields)

        # Independent counterexample 2: missing window 1 entirely is caught as missing key.
        missing_w1 = reconcile.window_facts(wrong_2_0_rows[:1])
        res_missing = reconcile.reconcile({"oracle": oracle, "missing_w1": missing_w1})
        self.assertFalse(res_missing["equal"])
        self.assertIn(
            ("missing_w1", (*sim_key, 1), "match", True, False),
            res_missing["differences"],
        )

        # Null preservation across phases (unknown is never 0).
        null_row = {
            "simulation_id": "sim-f009",
            "shard": "steam",
            "match_id": "f009",
            "window_index": 0,
            "events": 1,
            "hits": None,
            "kills": None,
            "damage": None,
        }
        self.assertEqual(
            reconcile.window_facts([null_row, null_row])[(*sim_key, 0)],
            {"events": 2, "hits": None, "kills": None, "damage": None},
        )

    def test_cr014_04_f011_filtered_page_counterexamples(self):
        self.assertEqual(f014.filtered_pages(), QA_F011_FILTERED_ORACLE)

        def make_pages(count, state, points=(), stats=None):
            charts = {"damage_by_distance": SimpleNamespace(state=state, points=points)}
            page = SimpleNamespace(match_count=count, charts=charts, stats=stats or {})
            return page, page

        # Counterexample 1: unfiltered snapshot (2 matches, 30 damage) must fail MapOne & MapMissing.
        unfiltered = reconcile.filtered_page(
            *make_pages(
                2,
                "ok",
                ({"numerator": 30.0},),
                {"players": SimpleNamespace(value=4, missing=0)},
            )
        )
        self.assertNotEqual(unfiltered, QA_F011_FILTERED_ORACLE["MapOne"])
        self.assertNotEqual(unfiltered, QA_F011_FILTERED_ORACLE["MapMissing"])

        # Counterexample 2: ignoring shard when counting distinct players (1 instead of 2)
        # or dropping missing_key (0 instead of 1) must fail MapPlayers.
        bad_shard = reconcile.filtered_page(
            *make_pages(
                3,
                "zero_denominator",
                (),
                {"players": SimpleNamespace(value=1, missing=1)},
            )
        )
        bad_missing = reconcile.filtered_page(
            *make_pages(
                3,
                "zero_denominator",
                (),
                {"players": SimpleNamespace(value=2, missing=0)},
            )
        )
        self.assertNotEqual(bad_shard, QA_F011_FILTERED_ORACLE["MapPlayers"])
        self.assertNotEqual(bad_missing, QA_F011_FILTERED_ORACLE["MapPlayers"])

    def test_reconcile_rounding_and_repeat_guards(self):
        self.assertEqual(reconcile.exact(0.0000000005), Decimal("1e-9"))
        self.assertIsNone(reconcile.exact(None))
        self.assertEqual(
            reconcile.totals({1: {"hits": None}, 2: {"hits": None}}),
            {"hits": None},
        )
        with self.assertRaises(ValueError):
            reconcile.reconcile({"only_one": {}})

        # repeat & compare safety guards.
        with self.assertRaises(BenchmarkError):
            repeat.repeat("drift", lambda i: i, output=lambda v: v)
        with self.assertRaises(ValueError):
            repeat.repeat("too_few", lambda i: 1, output=str, repeats=2)
        with self.assertRaises(ValueError):
            repeat.repeat("no_warmup", lambda i: 1, output=str, warmup=0)

        def rec(name, secs, output="d1", scope="s1"):
            sp = repeat.spread(secs)
            return {
                "name": name,
                "scope": scope,
                "output": output,
                "warmup_s": [5.0],
                "seconds": sp["values"],
                "median_s": sp["median"],
                "min_s": sp["min"],
                "max_s": sp["max"],
                "runs": [],
            }

        # Spark slower must be reported candidly when intervals do not overlap.
        cmp_slow = compare("engine", rec("reference", [1.0, 1.2, 1.4]), rec("spark", [4.0, 4.5, 5.0]))
        self.assertTrue(cmp_slow["conclusive"])
        self.assertEqual(cmp_slow["slower"], "spark")
        # Overlapping intervals must stay inconclusive.
        cmp_overlap = compare("engine", rec("reference", [1.0, 2.0, 3.0]), rec("spark", [2.5, 3.0, 3.5]))
        self.assertFalse(cmp_overlap["conclusive"])
        self.assertIsNone(cmp_overlap["slower"])
        # Different output or scope refused before comparing speed.
        with self.assertRaises(BenchmarkError):
            compare("engine", rec("reference", [1, 1, 1], output="a"), rec("spark", [2, 2, 2], output="b"))
        with self.assertRaises(BenchmarkError):
            compare("engine", rec("reference", [1, 1, 1], scope="a"), rec("spark", [2, 2, 2], scope="b"))

        # Results persistence: write-once, outside Git, tamper rejection.
        doc = {
            "environment": {},
            "measurements": [rec("m", [1.0, 2.0, 3.0])],
            "not_run": {"collector": not_run("no live calls")},
        }
        saved = save_results(self.root / "out/res.json", doc)
        self.assertEqual(load_results(saved), doc)
        with self.assertRaises(FileExistsError):
            save_results(saved, doc)
        with self.assertRaises(BenchmarkError):
            repeat.check_results({**doc, "measurements": [{**rec("m", [1.0, 2.0, 3.0]), "median_s": 9.0}]})
        (self.root / ".git").mkdir()
        with self.assertRaises(ValueError):
            save_results(self.root / "in_git.json", doc)

    def test_dataset_growth_source_rate_replicate_and_privacy_guards(self):
        # Growth does not double-count shared files.
        g = dataset.growth({"a": 100, "b": 200}, {"a": 100, "b": 200, "c": 50}, 2)
        self.assertEqual(
            g,
            {"added_bytes": 50, "shared_bytes": 300, "days": 2, "bytes_per_day": 25.0},
        )
        with self.assertRaises(ValueError):
            dataset.growth({}, {}, 0)

        # Source rate includes empty seconds inside bounds and excludes outside events.
        m = {"shard": "steam", "match_id": "m1", "start_at": "2026-12-01T00:00:00Z", "end_at": "2026-12-01T00:00:03Z"}
        ev = [
            {"shard": "steam", "match_id": "m1", "event_at": "2026-12-01T00:00:00Z"},
            {"shard": "steam", "match_id": "m1", "event_at": "2026-12-01T00:00:03Z"},
            {"shard": "steam", "match_id": "m1", "event_at": "2026-12-01T00:00:04Z"},
        ]
        sr = dataset.source_rate([m], ev)
        self.assertEqual(
            (sr["seconds"], sr["empty_seconds"], sr["events"], sr["events_outside"], sr["histogram"]),
            (4, 2, 2, 1, {0: 2, 1: 2}),
        )

        # Replicate rejects same/nested/unsafe paths; variety never leaks raw values.
        src = self.root / "src"
        put_pair(src, "m1", "steam", [hit(1, 1, 2, 0)], match_document("m1"))
        v = dataset.variety(src)
        self.assertNotIn("account.t", json.dumps(v))
        for bad_out, copies, ns in (
            (src, 1, "ns"),
            (src / "sub", 1, "ns"),
            (self.root / "out", 0, "ns"),
            (self.root / "out", 1, "../ns"),
        ):
            with self.subTest((bad_out, copies, ns)), self.assertRaises(ValueError):
                dataset.replicate(src, bad_out, copies, ns)

    def test_benchmark_report_preserves_pilot_and_limitations(self):
        text = (REPO_ROOT / "reports" / "benchmark.md").read_text(encoding="utf-8")
        self.assertIn("pilot.md", text)
        self.assertIn("NOT RUN", text)
        self.assertIn("tmpfs", text)
        self.assertIn("F009", text)
        self.assertIn("F011", text)
        self.assertIn("MapOne", text)
        self.assertIn("MapPlayers", text)
        self.assertIn("[1,1]", text)


class Task014IntegrationAcceptanceTest(unittest.TestCase):
    """Full offline integration QA for TASK-014 with real Kafka, Go, Spark local[2], and PostgreSQL."""

    @classmethod
    def setUpClass(cls):
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.root = Path(temporary.name)
        cls.data = cls.root / "data"
        cls.manifests = cls.root / "manifests"
        cls.manifests.mkdir()
        cls.kafka = os.environ["WWDM_KAFKA"]
        cls.run_uid = uuid.uuid4().hex[:8]
        cls.measurements, cls.comparisons = {}, []

        f014.build(cls.data)
        cls.start_services()
        cls.run_path_a_and_batch()
        cls.run_episodes()
        cls.run_path_b_and_recovery()
        cls.run_batch_benchmarks()
        cls.run_stream_benchmarks()
        cls.run_dataset_profile()
        cls.spark.stop()
        cls.finalize_results()

    @classmethod
    def start_services(cls):
        cls.binary = kafka_io.build_publisher(REPO_ROOT, cls.root / "publisher")
        _ensure_topics(cls.kafka, {topic: 3 for topic in TOPICS.values()})
        cls.sim_partitions = _topic_partition_count(cls.kafka, TOPICS[SIMULATION])

        admin = connect()
        cls.addClassCleanup(admin.close)
        cls.db_main = "wwdm_qa14_" + cls.run_uid
        cls.db_recovered = "wwdm_qa14_rec_" + cls.run_uid
        for dbname in (cls.db_main, cls.db_recovered):
            admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(dbname)))
            cls.addClassCleanup(
                admin.execute,
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(dbname)),
            )

        cls.conn = connect(conninfo.make_conninfo(os.environ["WWDM_PG_DSN"], dbname=cls.db_main))
        cls.addClassCleanup(cls.conn.close)
        install(cls.conn)

        cls.conn_recovered = connect(
            conninfo.make_conninfo(os.environ["WWDM_PG_DSN"], dbname=cls.db_recovered)
        )
        cls.addClassCleanup(cls.conn_recovered.close)
        install(cls.conn_recovered)

        cls.event_logs = cls.root / "spark-events"
        cls.event_logs.mkdir()
        started = time.perf_counter()
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("wwdm-qa-task014")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", "file://" + str(cls.event_logs))
            .config("spark.eventLog.compress", "false")
            .config("spark.eventLog.rolling.enabled", "false")
            .getOrCreate()
        )
        cls.startup_s = time.perf_counter() - started
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        server = cls.conn.execute("SHOW server_version").fetchone()[0]
        cls.environment = host.environment(
            cls.root,
            versions={**versions(cls.spark), "postgresql": server},
        )

    @classmethod
    def _batch(cls):
        snapshot = normalize_snapshot(cls.data, cls.root / "silver").path
        return snapshot, run_batch(cls.spark, cls.data, snapshot, cls.root / "batches")

    @classmethod
    def _publish(cls, conn, batch, after_write=None):
        return publish_snapshot(
            conn,
            load_batch(batch.path),
            after_write=after_write,
            expected_generation=current(conn)["generation"],
        )

    @classmethod
    def _collect_layers(cls, snapshot, batch):
        rows = {
            table: read_batch_table(cls.spark, batch.path, table).collect()
            for table in (*SILVER_TABLES, "quality", "contributions")
        }
        view = read_snapshot(cls.conn)
        layers = {
            "bronze": reconcile.bronze_facts(dataset.bronze_volume(cls.data)["inputs"]),
            "reference": reconcile.silver_facts(
                *(list(read_table(snapshot, t)) for t in SILVER_TABLES)
            ),
            "spark_silver": reconcile.silver_facts(*(rows[t] for t in SILVER_TABLES)),
            "gold": reconcile.gold_facts(rows["contributions"], rows["quality"]),
            "postgresql": reconcile.gold_facts(
                fetch(cls.conn, "unified"), fetch(cls.conn, "overview_quality")
            ),
        }
        unfiltered_ov, unfiltered_hi = overview(view), history(view)
        totals = (
            reconcile.gold_totals(rows["contributions"], rows["quality"]),
            reconcile.dashboard_totals(unfiltered_ov, unfiltered_hi),
            reconcile.filtered_page(unfiltered_ov, unfiltered_hi),
        )
        filtered = {}
        filtered_raw = {}
        for map_name in QA_F011_FILTERED_ORACLE:
            ov = overview(view, Filters(map=map_name))
            hi = history(view, Filters(map=map_name))
            filtered[map_name] = reconcile.filtered_page(ov, hi)
            filtered_raw[map_name] = (ov, hi)
        return layers, totals, filtered, filtered_raw

    @classmethod
    def _publisher(cls, mode, match_id, speed=None, extra=()):
        return kafka_io.start_publisher(
            cls.binary,
            mode,
            match_id,
            data_root=cls.data,
            manifest_dir=cls.manifests,
            broker=cls.kafka,
            speed=speed,
            extra=extra,
        )

    @classmethod
    def _play(cls, match_id, speed):
        return kafka_io.finish_publisher(cls._publisher("simulation", match_id, speed))

    @classmethod
    def _stream_config(cls, mode, generation, topic=None, max_offsets=1000):
        return StreamConfig(
            mode,
            cls.kafka,
            cls.root / "state",
            cls.data,
            cls.manifests,
            generation=generation,
            topic=topic,
            max_offsets_per_trigger=max_offsets,
            poll_s=0.2,
        )

    @classmethod
    def run_path_a_and_batch(cls):
        cls.batches, cls.states = {}, {}
        snap1, cls.batches["S1"] = cls._batch()
        cls.first_files = dataset.bronze_volume(cls.data)["files"]

        # Mid-publish failures at loaded and switched must leave canonical state untouched.
        cls.failed_publish_states = [canonical_state(cls.conn)]
        for point in ("loaded", "switched"):
            try:
                cls._publish(
                    cls.conn,
                    cls.batches["S1"],
                    lambda at, p=point: at == p and _interrupt(),
                )
            except _QAInterrupted:
                cls.failed_publish_states.append(canonical_state(cls.conn))

        cls._publish(cls.conn, cls.batches["S1"])
        cls.states["S1"] = canonical_state(cls.conn)
        cls._publish(cls.conn, cls.batches["S1"])  # idempotent retry
        cls.states["S1 again"] = canonical_state(cls.conn)
        cls.layers_s1, cls.pages_s1, cls.filtered_s1, cls.filtered_raw_s1 = cls._collect_layers(
            snap1, cls.batches["S1"]
        )

        # Late match F010 (damage 20) arrives while Kafka broker is stopped, then delivered again.
        f014.put_late(cls.data, 20)
        kafka_io.stop_broker()
        waiting = cls._publisher("incremental", QA_LATE_KEY[1], extra=("--attempts", "40"))
        time.sleep(1)
        cls.broker_restart_s = kafka_io.start_broker(cls.kafka, cls.root / "broker.log")
        cls.live_reports = [
            kafka_io.finish_publisher(waiting),
            kafka_io.finish_publisher(cls._publisher("incremental", QA_LATE_KEY[1])),
        ]
        cls.live_messages, _ = kafka_io.read_topic(cls.kafka, TOPICS[INCREMENTAL])
        cfg_a = cls._stream_config(INCREMENTAL, "qa-a")

        def publish_a(after_write=None):
            sessions = list(read_ledger(cfg_a.directory / "ledger.db", INCREMENTAL))
            publish_recent(cls.conn, sessions, after_write=after_write)

        run_stream(cls.spark, cfg_a)
        with open_ledger(cfg_a) as ledger:
            live_facts = reconcile.session_facts(ledger.sessions())
            cls.live_duplicates = sum(row["duplicates"] for row in ledger.rows("batches"))
        try:
            publish_a(_interrupt)
        except _QAInterrupted:
            cls.states["recent failed"] = canonical_state(cls.conn)
        publish_a()
        cls.states["recent"] = canonical_state(cls.conn)
        publish_a()
        cls.states["recent again"] = canonical_state(cls.conn)

        unified = reconcile.gold_facts(fetch(cls.conn, "unified"))
        cls.layers_a = {
            "oracle": {QA_LATE_KEY: _facts(3, 1, damage=20)},
            "kafka": reconcile.kafka_facts(
                json.loads(msg.value) for msg in cls.live_messages
            ),
            "ledger": live_facts,
            "postgresql": {QA_LATE_KEY: unified[QA_LATE_KEY]},
        }

        # S2 covers F010 (damage 20) -> recent becomes empty, total remains +20.
        _, cls.batches["S2"] = cls._batch()
        cls._publish(cls.conn, cls.batches["S2"])
        cls.states["S2"] = canonical_state(cls.conn)
        cls.recent_after_s2 = fetch(cls.conn, "recent")

        # Revision of F010 (damage 15) -> pending until S3 is published.
        f014.put_late(cls.data, 15)
        kafka_io.finish_publisher(cls._publisher("incremental", QA_LATE_KEY[1]))
        run_stream(cls.spark, cfg_a)
        publish_a()
        cls.states["pending"] = canonical_state(cls.conn)
        cls.pending_counts = [len(fetch(cls.conn, "pending"))]

        cls.snapshot, cls.batches["S3"] = cls._batch()
        cls._publish(cls.conn, cls.batches["S3"])
        cls.states["S3"] = canonical_state(cls.conn)
        cls.pending_counts.append(len(fetch(cls.conn, "pending")))
        cls.layers_s3, cls.pages_s3, cls.filtered_s3, cls.filtered_raw_s3 = cls._collect_layers(
            cls.snapshot, cls.batches["S3"]
        )

        # Publish S3 into the clean recovery DB so its historical state matches main DB.
        cls._publish(cls.conn_recovered, cls.batches["S3"])
        cls.recovered_db_canonical_before = canonical_state(cls.conn_recovered)

    @classmethod
    def run_episodes(cls):
        cls.reference_episodes = detect_snapshot(cls.snapshot, cls.root / "episodes")
        spark_ep = run_episodes(cls.spark, cls.batches["S3"].path, cls.root / "spark-episodes")
        cls.episode_parity = compare_reference(cls.spark, spark_ep.path, cls.reference_episodes)

    @classmethod
    def run_path_b_and_recovery(cls):
        cls.replays = []
        for _ in range(ROUNDS):
            procs = {name: cls._publisher("simulation", name, spd) for name, spd in REPLAYS.items()}
            cls.replays.append({name: kafka_io.finish_publisher(p) for name, p in procs.items()})
        cls.path_b_sim_ids = {
            rep["simulation_id"] for round_reps in cls.replays for rep in round_reps.values()
        }

        topic = TOPICS[SIMULATION]
        raw_sim, _ = kafka_io.read_topic(cls.kafka, topic)
        cls.path_b_messages = [
            m for m in raw_sim if json.loads(m.key)[0] in cls.path_b_sim_ids
        ]
        cls.initial_backlog_sessions = len({json.loads(m.key)[0] for m in raw_sim})

        # Duplicate every record of round 1 F009 with identical delivery keys.
        retried_sim = cls.replays[0]["f009"]["simulation_id"]
        again = [m for m in cls.path_b_messages if json.loads(m.key)[0] == retried_sim]
        cls.repeated = kafka_io.copy_records(cls.kafka, again, topic, cls.sim_partitions)
        cls.path_b_all_messages = cls.path_b_messages + again

        # Straight streaming run.
        straight = cls._stream_config(SIMULATION, "qa-straight", max_offsets=20)
        run_stream(cls.spark, straight)
        with open_ledger(straight) as ledger:
            cls.straight_state = ledger.logical_state()
            cls.straight_batches = ledger.rows("batches")
            cls.straight_lag = flow.lag_by_partition(ledger.rows("lag"))
            straight_session_facts = reconcile.session_facts(ledger.sessions(), by_session=True)

        # Interrupted and recovered streaming run.
        stopped = cls._stream_config(SIMULATION, "qa-stopped", max_offsets=20)
        checkpoint = stopped.directory / "checkpoint"
        cls.interrupted = False
        try:
            run_stream(
                cls.spark,
                stopped,
                after_write=lambda bid: bid == 1 and _interrupt(),
            )
        except StreamingQueryException:
            cls.interrupted = True
        with open_ledger(stopped) as ledger:
            cls.backlog = [
                flow.uncommitted(ledger.rows("batches"), flow.committed_batches(checkpoint))
            ]
        reached, t0 = {}, time.monotonic()
        run_stream(
            cls.spark,
            stopped,
            after_write=lambda bid: reached.setdefault(bid, time.monotonic() - t0),
        )
        cls.catch_up_s = reached.get(1)
        with open_ledger(stopped) as ledger:
            cls.restarted_state = ledger.logical_state()
            cls.backlog.append(
                flow.uncommitted(ledger.rows("batches"), flow.committed_batches(checkpoint))
            )

        # Write sessions to main DB (round 1, round 2, retry, recovered) and check canonical invariance.
        straight_sessions = list(read_ledger(straight.directory / "ledger.db", SIMULATION))
        recovered_sessions = list(read_ledger(stopped.directory / "ledger.db", SIMULATION))
        cls.written_counts, cls.states_b = [], {}

        def write_main(label, chosen):
            cls.written_counts.append(write_sessions(cls.conn, chosen, baseline_min_matches=1))
            cls.states_b[label] = canonical_state(cls.conn)

        for idx, reps in enumerate(cls.replays, 1):
            ids = {r["simulation_id"] for r in reps.values()}
            write_main(f"replay {idx}", [s for s in straight_sessions if s.simulation_id in ids])
        write_main("retry", straight_sessions)
        cls.f009_keys = [
            (reps[name]["simulation_id"], "steam", name)
            for reps in cls.replays
            for name in F009_MATCHES
        ]
        view_straight, windows_straight = cls._load_live_with_f009(cls.conn)
        write_main("recovered", recovered_sessions)

        # Independently write ONLY recovered ledger sessions into a fresh DB (cannot skip writes!).
        cls.written_fresh_recovered = write_sessions(
            cls.conn_recovered, recovered_sessions, baseline_min_matches=1
        )
        cls.recovered_db_canonical_after = canonical_state(cls.conn_recovered)
        view_fresh_rec, windows_fresh_rec = cls._load_live_with_f009(cls.conn_recovered)

        def f009_ledger_windows(state):
            return reconcile.ledger_window_facts(
                row for row in state["contributions"] if row["match_id"] in F009_MATCHES
            )

        cls.windows = {
            "oracle": {
                (*key, idx): facts
                for key in cls.f009_keys
                for idx, facts in enumerate(QA_F009_WINDOW_ORACLE)
            },
            "ledger_straight": f009_ledger_windows(cls.straight_state),
            "ledger_recovered": f009_ledger_windows(cls.restarted_state),
            "dashboard_straight": windows_straight,
            "dashboard_recovered_fresh_db": windows_fresh_rec,
        }
        cls.f012_details = [
            load_live(cls.conn, (reps["f012"]["simulation_id"], "steam", "f012"))[1]
            for reps in cls.replays
        ]
        cls.f012_recovered_details = [
            load_live(cls.conn_recovered, (reps["f012"]["simulation_id"], "steam", "f012"))[1]
            for reps in cls.replays
        ]

        expected_s3 = {**QA_EXPECTED_S1, QA_LATE_KEY: _facts(3, 1, damage=15)}
        cls.layers_b = {
            "oracle": {
                (rep["simulation_id"], "steam", name): expected_s3[("steam", name)]
                for reps in cls.replays
                for name, rep in reps.items()
            },
            "kafka": reconcile.kafka_facts(
                (json.loads(m.value) for m in cls.path_b_all_messages),
                by_session=True,
            ),
            "ledger": straight_session_facts,
            "dashboard_straight": reconcile.session_facts(view_straight, by_session=True),
            "dashboard_recovered_fresh_db": reconcile.session_facts(
                view_fresh_rec, by_session=True
            ),
        }

        # Live end-to-end latency on path B (before speed benchmarks keep backlog minimal).
        cls.live_latency = jobs.follow(
            cls.spark,
            cls._stream_config(SIMULATION, "qa-live"),
            cls.conn,
            lambda: cls._play(f014.PACE, 5),
            backlog_sessions=cls.initial_backlog_sessions,
        )
        cls.state_after_follow = canonical_state(cls.conn)

    @classmethod
    def _load_live_with_f009(cls, conn):
        sessions, _ = load_live(conn)
        windows = reconcile.window_facts(
            row
            for key in cls.f009_keys
            for row in load_live(conn, key)[1].windows
        )
        return sessions, windows

    @classmethod
    def _measure(cls, name, action, output, scope, observe=None):
        found, value = repeat.repeat(name, action, output=output, scope=scope, observe=observe)
        cls.measurements[name] = found
        return value

    @classmethod
    def _compare(cls, factor, base, other):
        cls.comparisons.append(compare(factor, cls.measurements[base], cls.measurements[other]))

    @classmethod
    def run_batch_benchmarks(cls):
        load_dir = cls.root / "load"
        cls.load_meta = dataset.replicate(cls.data, load_dir, QA_COPIES, f"qax{QA_COPIES}")
        cls.sizes = {"fixture": cls.data, cls.load_meta["namespace"]: load_dir}
        cls.sized_manifests = {"fixture": cls.batches["S3"].manifest}
        runs_dir = cls.root / "runs"

        for size, data_dir in cls.sizes.items():
            scope = f"{jobs.SILVER_SCOPE}:{size}"
            ref_path = cls._measure(
                f"reference:{size}",
                lambda i, d=data_dir, s=size: jobs.reference_silver(d, runs_dir / f"ref-{s}-{i}"),
                jobs.reference_digests,
                scope,
                host.Usage,
            )
            pq_path = cls._measure(
                f"spark:{size}",
                lambda i, d=data_dir, s=size, r=ref_path: jobs.spark_silver(
                    cls.spark, d, r, runs_dir / f"spark-{s}-{i}"
                ),
                partial(jobs.spark_digests, cls.spark),
                scope,
                host.Usage,
            )
            cls._compare("engine", f"reference:{size}", f"spark:{size}")
            for fmt, path in (("json", ref_path), ("parquet", pq_path)):
                cls._measure(
                    f"scan_{fmt}:{size}",
                    lambda i, f=fmt, p=path: jobs.scan_events(cls.spark, f, p),
                    list,
                    f"scan:{size}",
                )
            cls._compare("format", f"scan_json:{size}", f"scan_parquet:{size}")
            if size not in cls.sized_manifests:
                cls.sized_manifests[size] = run_batch(
                    cls.spark, data_dir, ref_path, cls.root / "batches"
                ).manifest

        cls.storage = compare_storage(
            cls.spark, cls.batches["S3"].path, cls.root / "storage", layouts=("month",)
        )

    @classmethod
    def run_stream_benchmarks(cls):
        cls.delivery = {}
        for speed in SPEEDS:
            reports = []

            def play_once(_idx, spd=speed, bucket=reports):
                rep = cls._play(f014.PACE, spd)
                bucket.append(rep)
                return rep

            cls._measure(
                f"publish:{speed}x",
                play_once,
                lambda rep: [rep["event_id_sha256"], rep["sent_count"]],
                "publish",
            )
            cls.delivery[speed] = [
                flow.replay_time(rep, "2026-12-01T00:00:00Z", "2026-12-01T00:00:06Z")
                for rep in reports[1:]
            ]
            if speed != SPEEDS[0]:
                cls._compare("speed", f"publish:{SPEEDS[0]}x", f"publish:{speed}x")

        cls.partition_keys, cls.throughput = {}, {}
        for count in PARTITIONS:
            topic = f"qa-bench-p{count}-{cls.run_uid}"
            kafka_io.create_topics(cls.kafka, {topic: count})
            kafka_io.copy_records(cls.kafka, cls.path_b_all_messages, topic, count)
            poll_times = []

            def read_once(_idx, t=topic, times=poll_times):
                msgs, secs = kafka_io.read_topic(cls.kafka, t)
                times.append(secs)
                return msgs

            msgs = cls._measure(f"kafka_read:p{count}", read_once, cls._by_key, "kafka_read")
            delivered = flow.count_deliveries(msgs)
            cls.partition_keys[count] = flow.keys_by_partition(msgs)

            def consume_once(idx, c=count, t=topic):
                cfg = cls._stream_config(SIMULATION, f"qa-p{c}-{idx}", t)
                run_stream(cls.spark, cfg)
                return cfg

            cls._measure(f"stream:p{count}", consume_once, cls._logical_state, "stream")
            cls.throughput[f"p{count}"] = {
                "delivered": delivered,
                "kafka_read": flow.throughput(delivered, poll_times[1:]),
                "spark": flow.throughput(delivered, cls.measurements[f"stream:p{count}"]["seconds"]),
            }

        cls._compare("partitions", f"kafka_read:p{PARTITIONS[0]}", f"kafka_read:p{PARTITIONS[1]}")
        cls._compare("partitions", f"stream:p{PARTITIONS[0]}", f"stream:p{PARTITIONS[1]}")

    @staticmethod
    def _by_key(messages):
        grouped = {}
        for m in messages:
            grouped.setdefault(m.key.decode(), []).append(m.value.decode())
        return grouped

    @staticmethod
    def _logical_state(cfg):
        with open_ledger(cfg) as ledger:
            return ledger.logical_state()

    @classmethod
    def run_dataset_profile(cls):
        cls.volumes = {size: dataset.bronze_volume(d) for size, d in cls.sizes.items()}
        cls.volume_reports = {
            size: dataset.volume_report(vol, cls.sized_manifests[size])
            for size, vol in cls.volumes.items()
        }
        cls.growth = dataset.growth(cls.first_files, cls.volumes["fixture"]["files"], 1)
        cls.source_rate = dataset.source_rate(
            list(read_table(cls.snapshot, "matches")), read_table(cls.snapshot, "events")
        )
        cls.variety = dataset.variety(cls.data)
        cls.coverage = dataset.coverage(cls.snapshot)

    @classmethod
    def finalize_results(cls):
        tasks = []
        for path in sorted(cls.event_logs.iterdir()):
            if path.is_file() and not path.name.startswith("."):
                with open(path, encoding="utf-8") as fh:
                    tasks += host.read_tasks(fh)

        cls.bottlenecks = {}
        for name, item in cls.measurements.items():
            if not name.startswith("spark:"):
                continue
            for run in item["runs"]:
                run["tasks"] = host.task_summary(tasks, run["started"], run["ended"])
            med_run = sorted(item["runs"], key=lambda r: r["seconds"])[1]
            summary = med_run["tasks"]
            total_task_s = sum(summary["task_s"].values())
            busy = max(med_run["seconds"] - summary["driver_s"], 0.0)
            cls.bottlenecks[name] = bottleneck(
                {
                    "driver": summary["driver_s"],
                    **{
                        kind: busy * sec / total_task_s if total_task_s else 0.0
                        for kind, sec in summary["task_s"].items()
                    },
                }
            )

        src_digest = host.source_digest(
            REPO_ROOT, ["pipelines", "services", "apps", "db", "internal", "benchmarks"]
        )
        out_path = save_results(
            cls.root / "results/qa_task014.json",
            {
                "environment": {
                    **cls.environment,
                    "source": src_digest,
                    "seed": None,
                    "snapshot_id": cls.batches["S3"].manifest["snapshot_id"],
                    "spark_startup_s": cls.startup_s,
                    "command": "python3 -m unittest discover -s tests/acceptance -p test_task014.py -v",
                },
                "measurements": list(cls.measurements.values()),
                "comparisons": cls.comparisons,
                "bottlenecks": cls.bottlenecks,
                "storage": cls.storage["variants"],
                "volume": {"sizes": cls.volume_reports, "growth": cls.growth},
                "variety": cls.variety,
                "coverage": cls.coverage,
                "publish": {f"{spd}x": runs for spd, runs in cls.delivery.items()},
                "throughput": cls.throughput,
                "not_run": {
                    "collector_pairs_per_hour": not_run(
                        "requires authorized live PUBG API calls, disallowed in TASK-014"
                    ),
                    "real_snapshot": not_run("no permitted real snapshot in offline QA runtime"),
                    "commit_sha": not_run("no Git metadata inside isolated QA runtime; see source digest"),
                },
            },
        )
        cls.results = load_results(out_path)

    # --- AC1 ---

    def _assert_layers_equal(self, topic, layers):
        found = reconcile.reconcile(layers)
        _evidence(topic, equal=found["equal"], differences=found["differences"], layers=found["layers"])
        self.assertTrue(found["equal"], found["differences"])

    def test_ac1_bronze_to_dashboard_and_oracle_alignment(self):
        self.assertEqual(f014.expected(), QA_EXPECTED_S1)
        self._assert_layers_equal("AC1 S1", {"oracle": QA_EXPECTED_S1, **self.layers_s1})
        self._assert_layers_equal(
            "AC1 S3",
            {"oracle": {**QA_EXPECTED_S1, QA_LATE_KEY: _facts(3, 1, damage=15)}, **self.layers_s3},
        )
        for label, (gold_tot, dash_tot, _unfiltered) in (("S1", self.pages_s1), ("S3", self.pages_s3)):
            _evidence("AC1 dashboard " + label, expected=gold_tot, actual=dash_tot)
            self.assertEqual(gold_tot, dash_tot)
        for batch in self.batches.values():
            self.assertTrue(batch.manifest["parity"]["equal"])
        self.assertEqual(set(self.batches["S3"].manifest["parity"]["tables"]), set(SCHEMAS))

    def test_ac1_path_a_mid_publish_failures_broker_restart_and_f010(self):
        self._assert_layers_equal("AC1 path A", self.layers_a)
        self.assertEqual([r["status"] for r in self.live_reports], ["complete", "complete"])
        self.assertGreaterEqual(len(self.live_messages), 10)
        self.assertEqual(self.live_duplicates, len(self.live_messages) - 5)

        self.assertEqual(len(self.failed_publish_states), 3)
        self.assertEqual(self.failed_publish_states[1:], self.failed_publish_states[:1] * 2)
        self.assertEqual(self.states["S1 again"], self.states["S1"])
        self.assertEqual(self.states["recent failed"], self.states["S1"])
        self.assertEqual(self.states["recent again"], self.states["recent"])

        base_damage = sum(f["damage"] for f in QA_EXPECTED_S1.values())
        base_matches = len(QA_EXPECTED_S1)
        expected_f010 = {
            "S1": (base_matches, base_damage),
            "recent": (base_matches + 1, base_damage + 20),
            "S2": (base_matches + 1, base_damage + 20),
            "pending": (base_matches + 1, base_damage + 20),
            "S3": (base_matches + 1, base_damage + 15),
        }
        actual_f010 = {
            k: (self.states[k]["match_count"], self.states[k]["damage"]) for k in expected_f010
        }
        _evidence(
            "AC1 F010",
            expected=expected_f010,
            actual=actual_f010,
            broker_restart_s=self.broker_restart_s,
        )
        self.assertEqual(actual_f010, expected_f010)
        self.assertEqual(self.recent_after_s2, [])
        self.assertEqual(self.pending_counts, [1, 0])

    def test_ac1_path_b_replays_canonical_isolation_and_recovery(self):
        self._assert_layers_equal("AC1 path B", self.layers_b)
        self.assertEqual(len(self.path_b_sim_ids), ROUNDS * len(REPLAYS))
        self.assertEqual(
            self.written_counts,
            [len(REPLAYS)] * ROUNDS + [ROUNDS * len(REPLAYS)] * 2,
        )
        self.assertEqual(self.written_fresh_recovered, ROUNDS * len(REPLAYS))

        # CR-014-02: independent per-session damage (10 and 15) and canonical checksum invariance.
        view = self.layers_b["dashboard_straight"]
        view_rec = self.layers_b["dashboard_recovered_fresh_db"]
        dmg_main = {
            m: [view[(r[m]["simulation_id"], "steam", m)]["damage"] for r in self.replays]
            for m in ("f007", "f010")
        }
        dmg_rec = {
            m: [view_rec[(r[m]["simulation_id"], "steam", m)]["damage"] for r in self.replays]
            for m in ("f007", "f010")
        }
        _evidence(
            "AC1 replays",
            sessions=len(view),
            damage_by_session=dmg_main,
            damage_by_session_recovered_fresh_db=dmg_rec,
            canonical_before=self.states["S3"],
            canonical_after=self.states_b,
            recovered_canonical_before=self.recovered_db_canonical_before,
            recovered_canonical_after=self.recovered_db_canonical_after,
        )
        self.assertEqual(dmg_main, {"f007": [Decimal(10)] * ROUNDS, "f010": [Decimal(15)] * ROUNDS})
        self.assertEqual(dmg_rec, dmg_main)
        for label, state in self.states_b.items():
            with self.subTest(label):
                self.assertEqual(state, self.states["S3"])
        self.assertEqual(self.state_after_follow, self.states["S3"])
        # Fresh recovery DB only published S3 (different generation/published_at/load_id than
        # main DB S1->S2->S3), so verify its own full checksum invariance across Path B writes
        # and verify all four canonical business totals match main DB S3.
        self.assertEqual(self.recovered_db_canonical_after, self.recovered_db_canonical_before)
        canonical_total_keys = ("match_count", "hits", "kills", "damage")
        main_totals = {k: self.states["S3"][k] for k in canonical_total_keys}
        self.assertEqual(
            {k: self.recovered_db_canonical_before[k] for k in canonical_total_keys},
            main_totals,
        )
        self.assertEqual(
            {k: self.recovered_db_canonical_after[k] for k in canonical_total_keys},
            main_totals,
        )

        # Deduplication & crash recovery.
        self.assertEqual(sum(r["duplicates"] for r in self.straight_batches), self.repeated)
        self.assertTrue(self.interrupted)
        self.assertEqual(self.restarted_state, self.straight_state)
        _evidence(
            "AC1 restart",
            equal=self.restarted_state == self.straight_state,
            backlog_after_failure=self.backlog[0],
            backlog_after_restart=self.backlog[1],
            catch_up_s=self.catch_up_s,
        )
        self.assertGreater(self.backlog[0], 0)
        self.assertEqual(self.backlog[1], 0)
        self.assertIsNotNone(self.catch_up_s)

    def test_ac1_f008_ordering_reject_and_5x_pace(self):
        for reps in self.replays:
            rep = reps["f008"]
            vals = [
                json.loads(m.value)
                for m in self.path_b_messages
                if json.loads(m.key)[0] == rep["simulation_id"]
            ]
            events = [v for v in vals if "event_id" in v]
            due = [flow.epoch(v["simulation_time"]) for v in events]
            self.assertEqual([v["event_index"] for v in events], [1, 0, 2])
            for sec, want in zip(due, (0.0, 6.0, 6.0)):
                self.assertAlmostEqual(sec - due[0], want, places=3)
            self.assertEqual([r["event_index"] for r in rep["rejects"]], [3])

    def test_ac1_f009_windows_straight_and_recovered_fresh_db(self):
        self.assertEqual(len(set(self.f009_keys)), ROUNDS * len(F009_MATCHES))
        self.assertGreater(self.repeated, 0)
        hits_by_layer = {
            layer: [[facts.get((*key, idx), {}).get("hits") for idx in range(2)] for key in self.f009_keys]
            for layer, facts in self.windows.items()
        }
        damage_by_layer = {
            layer: [[facts.get((*key, idx), {}).get("damage") for idx in range(2)] for key in self.f009_keys]
            for layer, facts in self.windows.items()
        }
        want_hits = [[1, 1]] * len(self.f009_keys)
        want_damage = [[Decimal(10), Decimal(10)]] * len(self.f009_keys)
        _evidence(
            "AC1 F009 windows",
            expected_hits=want_hits,
            actual_hits=hits_by_layer,
            expected_damage=want_damage,
            actual_damage=damage_by_layer,
        )
        for layer in self.windows:
            with self.subTest(layer=layer):
                self.assertEqual(hits_by_layer[layer], want_hits)
                self.assertEqual(damage_by_layer[layer], want_damage)
        self._assert_layers_equal("AC1 F009 reconcile", self.windows)

    def test_ac1_f011_filtered_dashboard_and_f007_null_kill_share(self):
        for snap_name, actual, raw_pages, pages_tuple in (
            ("S1", self.filtered_s1, self.filtered_raw_s1, self.pages_s1),
            ("S3", self.filtered_s3, self.filtered_raw_s3, self.pages_s3),
        ):
            _evidence("AC1 F011 " + snap_name, expected=QA_F011_FILTERED_ORACLE, actual=actual)
            for map_name, want in QA_F011_FILTERED_ORACLE.items():
                with self.subTest(snapshot=snap_name, map=map_name):
                    self.assertEqual(actual[map_name], want)

            # Direct Page assertions: F007 zero-kill null share & F011 distinct player accounts.
            ov_one, hi_one = raw_pages["MapOne"]
            self.assertEqual((ov_one.match_count, hi_one.match_count), (1, 1))
            self.assertEqual(hi_one.charts["weapon_kills"].state, "zero_denominator")
            self.assertEqual(hi_one.charts["weapon_kills"].points, ())

            ov_two, hi_two = raw_pages["MapTwo"]
            self.assertEqual((ov_two.match_count, hi_two.match_count), (1, 1))
            self.assertEqual(hi_two.charts["weapon_kills"].state, "zero_denominator")

            ov_miss, hi_miss = raw_pages["MapMissing"]
            self.assertEqual((ov_miss.match_count, hi_miss.match_count), (0, 0))
            self.assertEqual(
                {c.state for p in (ov_miss, hi_miss) for c in p.charts.values()},
                {"empty"},
            )

            ov_pl, hi_pl = raw_pages["MapPlayers"]
            self.assertEqual((ov_pl.match_count, hi_pl.match_count), (3, 3))
            self.assertEqual(ov_pl.stats["players"].value, 2)
            self.assertEqual(ov_pl.stats["players"].missing, 1)

            # Live counterexample: unfiltered snapshot page must not match MapOne or MapMissing.
            unfiltered_fp = pages_tuple[2]
            self.assertNotEqual(unfiltered_fp, QA_F011_FILTERED_ORACLE["MapOne"])
            self.assertNotEqual(unfiltered_fp, QA_F011_FILTERED_ORACLE["MapMissing"])

    def test_ac1_f012_live_baseline_and_f013_episodes(self):
        for group_name, details in (
            ("straight", self.f012_details),
            ("recovered_fresh_db", self.f012_recovered_details),
        ):
            for detail in details:
                with self.subTest(group=group_name, sim=detail.session["simulation_id"]):
                    s = detail.session
                    self.assertEqual(
                        (s["alive_teams"], s["baseline_n"], s["baseline_damage"]),
                        (1, 1, Decimal(5)),
                    )
        self.assertTrue(self.episode_parity["equal"], self.episode_parity)
        for name, (_, want) in QA_F013_ORACLE.items():
            with self.subTest(name=name):
                rows = [r for r in self.reference_episodes.episodes if r["match_id"] == name]
                self.assertEqual([outcome(r) for r in of_pair(rows)], want)

    # --- AC2 ---

    def test_ac2_volume_and_growth_two_sizes(self):
        small_vol, large_vol = self.volumes["fixture"], self.volumes[self.load_meta["namespace"]]
        _evidence("AC2 growth", **self.growth)
        for size, rep in self.volume_reports.items():
            _evidence("AC2 volume " + size, **rep)
            self.assertEqual(set(rep["parquet"]["layers"]), {"silver", "gold"})
            self.assertGreater(rep["parquet"]["json_over_parquet"], 0)
            self.assertNotIn("f009", json.dumps(rep))
            silver_meta = {
                t: {"rows": rep["tables"][t]["rows"], "digest": rep["tables"][t]["digest"]}
                for t in SCHEMAS
            }
            for eng in ("reference", "spark"):
                self.assertEqual(digest_of(silver_meta), self.measurements[f"{eng}:{size}"]["output"])

        self.assertEqual(self.results["volume"]["sizes"], self.volume_reports)
        small_ev = self.volume_reports["fixture"]["tables"]["events"]["rows"]
        large_ev = self.volume_reports[self.load_meta["namespace"]]["tables"]["events"]["rows"]
        self.assertEqual(large_ev, QA_COPIES * small_ev)
        self.assertEqual(large_vol["events"], QA_COPIES * small_vol["events"])
        self.assertEqual(small_vol["matches"], len(QA_EXPECTED_S1) + 1)
        self.assertEqual(small_vol["failed"], 1)
        self.assertEqual(large_vol["failed"], 0)
        self.assertGreater(self.growth["added_bytes"], 0)
        self.assertGreater(self.growth["shared_bytes"], 0)

    def test_ac2_velocity_wall_time_lag_and_latency(self):
        _evidence("AC2 source rate", **self.source_rate)
        self.assertGreater(self.source_rate["empty_seconds"], 0)

        for speed, runs in self.delivery.items():
            _evidence(f"AC2 publish {speed}x", runs=runs)
            for run in runs:
                self.assertAlmostEqual(run["scheduled_s"], 6.0 / speed, places=6)
                self.assertGreater(run["delivery_s"], 0.0)
                self.assertAlmostEqual(run["ack_per_s"] * run["elapsed_s"], 7.0, places=6)

        expected_s3 = {**QA_EXPECTED_S1, QA_LATE_KEY: _facts(3, 1, damage=15)}
        want_distinct = ROUNDS * sum(expected_s3[("steam", n)]["events"] for n in REPLAYS)
        want_events = want_distinct + expected_s3[("steam", "f009")]["events"]
        want_controls = (ROUNDS * len(REPLAYS) + 1) * 2
        for name, item in self.throughput.items():
            _evidence("AC2 throughput " + name, expected_distinct=want_distinct, **item)
            c = item["delivered"]
            self.assertEqual(c["distinct_events"], want_distinct)
            self.assertEqual(c["events"], want_events)
            self.assertEqual(c["controls"], want_controls)
            self.assertEqual(c["records"], want_events + want_controls)
            for stage in ("kafka_read", "spark"):
                for ev_s, rec_s in zip(item[stage]["events_per_s"], item[stage]["records_per_s"]):
                    self.assertLess(ev_s, rec_s)

        _evidence("AC2 lag", by_batch=self.straight_lag)
        self.assertEqual(set(self.straight_lag[max(self.straight_lag)].values()), {0})
        _evidence(
            "AC2 latency",
            **{k: self.live_latency[k] for k in ("events", "p50_s", "p95_s", "max_s", "catch_up_s")},
        )
        self.assertEqual(self.live_latency["events"], self.live_latency["report"]["sent_count"])
        self.assertEqual(self.live_latency["events"], 7)
        self.assertGreaterEqual(self.live_latency["p50_s"], 0.0)
        self.assertLessEqual(self.live_latency["p50_s"], self.live_latency["p95_s"])
        self.assertLessEqual(self.live_latency["p95_s"], self.live_latency["max_s"])

    def test_ac2_variety_coverage_and_resources(self):
        _evidence(
            "AC2 variety",
            **{k: self.variety[k] for k in ("failed", "known_events", "unknown_events", "event_types")},
        )
        for dom_name, dom in self.variety["domains"].items():
            _evidence("AC2 variety " + dom_name, **dom)
        _evidence("AC2 coverage", **self.coverage)

        self.assertEqual(set(self.variety["domains"]), set(dataset.DOMAINS))
        self.assertEqual(self.variety["failed"], 1)
        self.assertNotIn("account.t", json.dumps(self.variety))
        self.assertEqual(
            self.variety["domains"]["combat"]["fields"]["damage"]["types"],
            {"int": self.variety["event_types"]["LogPlayerTakeDamage"]},
        )
        self.assertEqual(self.coverage["bot_signal"], "unknown_only")

        _evidence("AC2 environment", **self.results["environment"])
        for name, item in self.measurements.items():
            if name.startswith(("reference:", "spark:")):
                run_resources = []
                for run in item["runs"]:
                    self.assertGreater(run["usage"]["peak_rss_sum_bytes"], 0)
                    entry = {"seconds": run["seconds"], "usage": run["usage"]}
                    if "tasks" in run:
                        self.assertGreater(run["tasks"]["tasks"], 0)
                        entry["tasks"] = run["tasks"]
                    run_resources.append(entry)
                _evidence("AC2 resources " + name, runs=run_resources)

    # --- AC3 ---

    def test_ac3_one_factor_comparisons_codec_and_partitions(self):
        for item in self.comparisons:
            _evidence("AC3 comparison", **item)
        self.assertEqual(
            [c["factor"] for c in self.comparisons],
            ["engine", "format"] * 2 + ["speed"] * 3 + ["partitions"] * 2,
        )
        for v in self.storage["variants"]:
            _evidence("AC3 codec", **v)
        self.assertEqual([v["codec"] for v in self.storage["variants"]], ["snappy", "zstd"])

        _evidence("AC3 partitions", keys=self.partition_keys)
        p1, p3 = self.partition_keys[PARTITIONS[0]], self.partition_keys[PARTITIONS[1]]
        self.assertEqual((p1["keys"], p1["records"]), (p3["keys"], p3["records"]))
        self.assertEqual(len(p1["partitions"]), 1)
        self.assertGreaterEqual(len(p3["partitions"]), 2)

    # --- AC4 ---

    def test_ac4_raw_runs_bottlenecks_and_not_run(self):
        self.assertEqual(len(self.results["measurements"]), len(self.measurements))
        for item in self.results["measurements"]:
            _evidence(
                "AC4 runs",
                **{
                    k: item[k]
                    for k in ("name", "scope", "output", "warmup_s", "seconds", "median_s", "min_s", "max_s")
                },
            )
            self.assertEqual(len(item["warmup_s"]), 1)
            self.assertGreaterEqual(len(item["seconds"]), repeat.MIN_REPEATS)
        for name, item in self.bottlenecks.items():
            _evidence("AC4 bottleneck " + name, **item)
        _evidence("AC4 not_run", **self.results["not_run"])
        self.assertEqual(set(self.bottlenecks), {f"spark:{s}" for s in self.sizes})
        self.assertEqual(
            set(self.results["not_run"]),
            {"collector_pairs_per_hour", "real_snapshot", "commit_sha"},
        )
        for entry in self.results["not_run"].values():
            self.assertEqual(entry["status"], repeat.NOT_RUN)
            self.assertTrue(entry["reason"])


if __name__ == "__main__":
    unittest.main()
