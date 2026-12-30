"""F014 through every layer with real Kafka, Go, Spark and PostgreSQL, run once.

Synthetic data only. setUpClass runs the scenario and stops Spark. The tests only read
what it collected. EVIDENCE lines have expected and actual values and the raw runs.
"""

import json
import os
import tempfile
import time
import unittest
import uuid
from functools import partial
from pathlib import Path

from psycopg import conninfo, sql
from pyspark.errors import StreamingQueryException
from pyspark.sql import SparkSession

from apps.dashboard import Filters, history, overview, read_snapshot
from apps.dashboard.live import load_live
from benchmarks import dataset, f014, flow, host, jobs, kafka_io, reconcile
from benchmarks.repeat import (
    bottleneck,
    compare,
    digest_of,
    load_results,
    not_run,
    repeat,
    save_results,
)
from pipelines.episodes import detect_snapshot
from pipelines.episodes.test_episodes import f013, of_pair, outcome
from pipelines.normalize import SCHEMAS, normalize_snapshot, read_table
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

ROOT = Path(__file__).resolve().parents[1]
# f007 and f010 are the two matches of the F010 oracle, with damage 10 and 15.
REPLAYS = {"f007": 30, "f008": 5, "f009": 30, "f009old": 30, "f010": 30, "f012": 30}
F009 = ("f009", "f009old")  # the same telemetry in two years
ROUNDS = 2  # path B replays every match twice
SPEEDS = (1, 5, 10, 30)
COPIES = 10
PARTITIONS = (1, 3)
SILVER = ("matches", "participants", "events", "kill_events", "rejects")


class Interrupted(Exception):
    pass


def evidence(topic, **values):
    print("\nEVIDENCE " + json.dumps({"topic": topic, **values}, default=str,
                                     separators=(",", ":")), flush=True)


def interrupt(*_):
    raise Interrupted


class F014Test(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.root = Path(temporary.name)
        cls.data, cls.manifests = cls.root / "data", cls.root / "manifests"
        cls.manifests.mkdir()
        cls.kafka = os.environ["WWDM_KAFKA"]
        cls.measurements, cls.comparisons = {}, []
        f014.build(cls.data)
        cls.start_services()
        cls.path_a()
        cls.episodes()
        cls.path_b()
        cls.measure_batch()
        cls.measure_stream()
        cls.dataset_profile()
        cls.spark.stop()  # completes the event log
        cls.finish()

    # Scenario

    @classmethod
    def start_services(cls):
        cls.binary = kafka_io.build_publisher(ROOT, cls.root / "publisher")
        kafka_io.create_topics(cls.kafka, {topic: 3 for topic in TOPICS.values()})
        admin = connect()
        cls.addClassCleanup(admin.close)
        name = "wwdm_bench_" + uuid.uuid4().hex
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        cls.addClassCleanup(admin.execute, sql.SQL(
            "DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        cls.conn = connect(conninfo.make_conninfo(
            os.environ["WWDM_PG_DSN"], dbname=name))
        cls.addClassCleanup(cls.conn.close)
        install(cls.conn)
        logs = cls.root / "spark-events"
        logs.mkdir()
        started = time.perf_counter()
        cls.spark = SparkSession.builder.master("local[2]").appName("wwdm-bench") \
            .config("spark.ui.showConsoleProgress", "false") \
            .config("spark.eventLog.enabled", "true") \
            .config("spark.eventLog.dir", "file://" + str(logs)) \
            .config("spark.eventLog.compress", "false") \
            .config("spark.eventLog.rolling.enabled", "false").getOrCreate()
        cls.startup_s = time.perf_counter() - started
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        server = cls.conn.execute("SHOW server_version").fetchone()[0]
        cls.environment = host.environment(
            cls.root, versions={**versions(cls.spark), "postgresql": server})

    @classmethod
    def batch(cls):
        """Reference and Spark batch of the current Bronze."""
        snapshot = normalize_snapshot(cls.data, cls.root / "silver").path
        return snapshot, run_batch(cls.spark, cls.data, snapshot, cls.root / "batches")

    @classmethod
    def publish(cls, batch, after_write=None):
        return publish_snapshot(
            cls.conn, load_batch(batch.path), after_write=after_write,
            expected_generation=current(cls.conn)["generation"])

    @classmethod
    def layers(cls, snapshot, batch):
        """Facts of every batch layer, the totals of Gold and of both pages, and the
        pages with each map filter of F011."""
        rows = {table: read_batch_table(cls.spark, batch.path, table).collect()
                for table in (*SILVER, "quality", "contributions")}
        view = read_snapshot(cls.conn)
        return {
            "bronze": reconcile.bronze_facts(
                dataset.bronze_volume(cls.data)["inputs"]),
            "reference": reconcile.silver_facts(
                *(list(read_table(snapshot, table)) for table in SILVER)),
            "spark_silver": reconcile.silver_facts(*(rows[t] for t in SILVER)),
            "gold": reconcile.gold_facts(rows["contributions"], rows["quality"]),
            "postgresql": reconcile.gold_facts(
                fetch(cls.conn, "unified"), fetch(cls.conn, "overview_quality")),
        }, (reconcile.gold_totals(rows["contributions"], rows["quality"]),
            reconcile.dashboard_totals(overview(view), history(view))), {
                name: reconcile.filtered_page(
                    overview(view, Filters(map=name)), history(view, Filters(map=name)))
                for name in f014.filtered_pages()}

    @classmethod
    def publisher(cls, mode, match_id, speed=None, extra=()):
        return kafka_io.start_publisher(
            cls.binary, mode, match_id, data_root=cls.data,
            manifest_dir=cls.manifests, broker=cls.kafka, speed=speed, extra=extra)

    @classmethod
    def play(cls, match_id, speed):
        return kafka_io.finish_publisher(cls.publisher("simulation", match_id, speed))

    @classmethod
    def config(cls, mode, generation, topic=None, max_offsets=1000):
        return StreamConfig(
            mode, cls.kafka, cls.root / "state", cls.data, cls.manifests,
            generation=generation, topic=topic, max_offsets_per_trigger=max_offsets,
            poll_s=0.2)

    @classmethod
    def path_a(cls):
        """F010: snapshot, new match, the snapshot that covers it, a new revision."""
        cls.batches, cls.states = {}, {}
        snapshot, cls.batches["S1"] = cls.batch()
        cls.first_files = dataset.bronze_volume(cls.data)["files"]
        cls.failed_states = [canonical_state(cls.conn)]
        for step in ("loaded", "switched"):
            try:
                cls.publish(cls.batches["S1"],
                            lambda at, step=step: at == step and interrupt())
            except Interrupted:
                cls.failed_states.append(canonical_state(cls.conn))
        cls.publish(cls.batches["S1"])
        cls.states["S1"] = canonical_state(cls.conn)
        cls.publish(cls.batches["S1"])  # a retry after the commit
        cls.states["S1 again"] = canonical_state(cls.conn)
        cls.layers_s1, cls.pages_s1, cls.filtered_s1 = cls.layers(
            snapshot, cls.batches["S1"])

        # The broker is down when the new match arrives, and it is sent twice.
        f014.put_late(cls.data, 20)
        kafka_io.stop_broker()
        waiting = cls.publisher("incremental", f014.LATE[1], extra=("--attempts", "40"))
        time.sleep(1)
        cls.broker_restart_s = kafka_io.start_broker(
            cls.kafka, cls.root / "broker.log")
        cls.live_reports = [kafka_io.finish_publisher(waiting), kafka_io.finish_publisher(
            cls.publisher("incremental", f014.LATE[1]))]
        cls.live_messages, _ = kafka_io.read_topic(cls.kafka, TOPICS[INCREMENTAL])
        config = cls.config(INCREMENTAL, "a")

        def recent(after_write=None):
            sessions = list(read_ledger(config.directory / "ledger.db", INCREMENTAL))
            publish_recent(cls.conn, sessions, after_write=after_write)

        run_stream(cls.spark, config)
        with open_ledger(config) as ledger:
            live = reconcile.session_facts(ledger.sessions())
            cls.live_duplicates = sum(
                row["duplicates"] for row in ledger.rows("batches"))
        try:
            recent(interrupt)
        except Interrupted:
            cls.states["recent failed"] = canonical_state(cls.conn)
        recent()
        cls.states["recent"] = canonical_state(cls.conn)
        recent()
        cls.states["recent again"] = canonical_state(cls.conn)
        unified = reconcile.gold_facts(fetch(cls.conn, "unified"))
        cls.layers_a = {
            "oracle": {f014.LATE: f014.late_facts(20)},
            "kafka": reconcile.kafka_facts(
                json.loads(message.value) for message in cls.live_messages),
            "ledger": live, "postgresql": {f014.LATE: unified[f014.LATE]}}

        _, cls.batches["S2"] = cls.batch()
        cls.publish(cls.batches["S2"])
        cls.states["S2"] = canonical_state(cls.conn)
        cls.recent_after_s2 = fetch(cls.conn, "recent")

        f014.put_late(cls.data, 15)
        kafka_io.finish_publisher(cls.publisher("incremental", f014.LATE[1]))
        run_stream(cls.spark, config)
        recent()
        cls.states["pending"] = canonical_state(cls.conn)
        cls.pending = [len(fetch(cls.conn, "pending"))]
        cls.snapshot, cls.batches["S3"] = cls.batch()
        cls.publish(cls.batches["S3"])
        cls.states["S3"] = canonical_state(cls.conn)
        cls.pending.append(len(fetch(cls.conn, "pending")))
        cls.layers_s3, cls.pages_s3, cls.filtered_s3 = cls.layers(
            cls.snapshot, cls.batches["S3"])

    @classmethod
    def episodes(cls):
        cls.reference_episodes = detect_snapshot(cls.snapshot, cls.root / "episodes")
        found = run_episodes(cls.spark, cls.batches["S3"].path,
                             cls.root / "spark-episodes")
        cls.episode_parity = compare_reference(
            cls.spark, found.path, cls.reference_episodes)

    @classmethod
    def path_b(cls):
        """Two rounds of interleaved replays, read straight and with an interruption.

        Every round has new simulation IDs. Apart from that, the records of one
        session of F009 are delivered again with the same delivery keys.
        """
        cls.replays = []
        for _ in range(ROUNDS):
            running = {name: cls.publisher("simulation", name, speed)
                       for name, speed in REPLAYS.items()}
            cls.replays.append({name: kafka_io.finish_publisher(process)
                                for name, process in running.items()})
        topic = TOPICS[SIMULATION]
        cls.messages, _ = kafka_io.read_topic(cls.kafka, topic)
        retried = cls.replays[0]["f009"]["simulation_id"]
        again = [message for message in cls.messages
                 if json.loads(message.key)[0] == retried]
        cls.repeated = kafka_io.copy_records(cls.kafka, again, topic, 3)

        straight = cls.config(SIMULATION, "straight", max_offsets=20)
        run_stream(cls.spark, straight)
        with open_ledger(straight) as ledger:
            cls.straight = ledger.logical_state()
            cls.straight_batches = ledger.rows("batches")
            cls.straight_lag = flow.lag_by_partition(ledger.rows("lag"))
            facts = reconcile.session_facts(ledger.sessions(), by_session=True)

        stopped = cls.config(SIMULATION, "stopped", max_offsets=20)
        checkpoint = stopped.directory / "checkpoint"

        def stop(batch_id):
            if batch_id == 1:
                raise Interrupted

        cls.interrupted = False
        try:
            run_stream(cls.spark, stopped, after_write=stop)
        except StreamingQueryException:
            cls.interrupted = True
        with open_ledger(stopped) as ledger:
            cls.backlog = [flow.uncommitted(
                ledger.rows("batches"), flow.committed_batches(checkpoint))]
        reached, started = {}, time.monotonic()
        run_stream(cls.spark, stopped, after_write=lambda batch_id: reached.setdefault(
            batch_id, time.monotonic() - started))
        cls.catch_up_s = reached.get(1)
        with open_ledger(stopped) as ledger:
            cls.restarted = ledger.logical_state()
            cls.backlog.append(flow.uncommitted(
                ledger.rows("batches"), flow.committed_batches(checkpoint)))

        sessions = list(read_ledger(straight.directory / "ledger.db", SIMULATION))
        cls.written, cls.states_b = [], {}

        def write(label, chosen):
            cls.written.append(
                write_sessions(cls.conn, chosen, baseline_min_matches=1))
            cls.states_b[label] = canonical_state(cls.conn)

        for number, reports in enumerate(cls.replays, 1):
            ids = {report["simulation_id"] for report in reports.values()}
            write(f"replay {number}",
                  [row for row in sessions if row.simulation_id in ids])
        cls.f009 = [(reports[name]["simulation_id"], "steam", name)
                    for reports in cls.replays for name in F009]

        def shown():
            """Sessions and the windows of F009 that the live dashboard reads."""
            return load_live(cls.conn)[0], reconcile.window_facts(
                row for key in cls.f009 for row in load_live(cls.conn, key)[1].windows)

        write("retry", sessions)
        view, windows = shown()
        # The ledger of the interrupted run takes over the same sessions.
        write("recovered", list(read_ledger(
            stopped.directory / "ledger.db", SIMULATION)))
        view_recovered, windows_recovered = shown()

        def of_f009(state):
            return reconcile.ledger_window_facts(
                row for row in state["contributions"] if row["match_id"] in F009)

        cls.windows = {
            "oracle": {(*key, index): facts for key in cls.f009
                       for index, facts in enumerate(f014.window_oracle())},
            "ledger": of_f009(cls.straight),
            "ledger_recovered": of_f009(cls.restarted),
            "dashboard": windows, "dashboard_recovered": windows_recovered}
        cls.f012 = [load_live(cls.conn, (
            reports["f012"]["simulation_id"], "steam", "f012"))[1]
            for reports in cls.replays]
        expected = {**f014.expected(), f014.LATE: f014.late_facts(15)}
        cls.layers_b = {
            "oracle": {(report["simulation_id"], "steam", name): expected["steam", name]
                       for reports in cls.replays for name, report in reports.items()},
            "kafka": reconcile.kafka_facts(
                (json.loads(message.value) for message in cls.messages + again),
                by_session=True),
            "ledger": facts,
            "dashboard": reconcile.session_facts(view, by_session=True),
            "dashboard_recovered": reconcile.session_facts(
                view_recovered, by_session=True)}

    # Measurements

    @classmethod
    def measure(cls, name, action, output, scope, observe=None):
        found, value = repeat(name, action, output=output, scope=scope,
                              observe=observe)
        cls.measurements[name] = found
        return value

    @classmethod
    def compare(cls, factor, base, other):
        cls.comparisons.append(
            compare(factor, cls.measurements[base], cls.measurements[other]))

    @classmethod
    def measure_batch(cls):
        """Reference and Spark, JSON and Parquet, codecs, each at two sizes."""
        load = cls.root / "load"
        cls.load = dataset.replicate(cls.data, load, COPIES, f"x{COPIES}")
        cls.sizes = {"fixture": cls.data, cls.load["namespace"]: load}
        cls.sized = {"fixture": cls.batches["S3"].manifest}  # the same Bronze
        out = cls.root / "runs"
        for size, data in cls.sizes.items():
            scope = f"{jobs.SILVER_SCOPE}:{size}"
            reference = cls.measure(
                f"reference:{size}",
                lambda i, data=data, size=size: jobs.reference_silver(
                    data, out / f"reference-{size}-{i}"),
                jobs.reference_digests, scope, host.Usage)
            parquet = cls.measure(
                f"spark:{size}",
                lambda i, data=data, size=size, reference=reference: jobs.spark_silver(
                    cls.spark, data, reference, out / f"spark-{size}-{i}"),
                partial(jobs.spark_digests, cls.spark), scope, host.Usage)
            cls.compare("engine", f"reference:{size}", f"spark:{size}")
            for kind, path in (("json", reference), ("parquet", parquet)):
                cls.measure(
                    f"scan_{kind}:{size}",
                    lambda i, kind=kind, path=path: jobs.scan_events(
                        cls.spark, kind, path), list, f"scan:{size}")
            cls.compare("format", f"scan_json:{size}", f"scan_parquet:{size}")
            if size not in cls.sized:  # Gold of this size, for its volume only
                cls.sized[size] = run_batch(
                    cls.spark, data, reference, cls.root / "batches").manifest
        cls.storage = compare_storage(cls.spark, cls.batches["S3"].path,
                                      cls.root / "storage", layouts=("month",))

    @classmethod
    def measure_stream(cls):
        """Playback speeds, then one and three partitions, then the live latency."""
        cls.delivery, simulations = {}, ROUNDS * len(REPLAYS)
        for speed in SPEEDS:
            reports = []

            def play(index, speed=speed, reports=reports):
                reports.append(cls.play(f014.PACE, speed))
                return reports[-1]

            cls.measure(f"publish:{speed}x", play,
                        lambda report: [report["event_id_sha256"], report["sent_count"]],
                        "publish")
            simulations += len(reports)
            cls.delivery[speed] = [
                flow.replay_time(report, "2026-12-01T00:00:00Z", "2026-12-01T00:00:06Z")
                for report in reports[1:]]
            if speed != SPEEDS[0]:
                cls.compare("speed", f"publish:{SPEEDS[0]}x", f"publish:{speed}x")

        cls.pace_sessions = simulations - ROUNDS * len(REPLAYS)
        messages, _ = kafka_io.read_topic(cls.kafka, TOPICS[SIMULATION])
        cls.keys, cls.throughput = {}, {}
        for count in PARTITIONS:
            topic = f"bench-p{count}"
            kafka_io.create_topics(cls.kafka, {topic: count})
            kafka_io.copy_records(cls.kafka, messages, topic, count)
            polls = []

            def read(index, topic=topic, polls=polls):
                found, seconds = kafka_io.read_topic(cls.kafka, topic)
                polls.append(seconds)
                return found

            found = cls.measure(f"kafka_read:p{count}", read, cls.by_key, "kafka_read")
            delivered = flow.count_deliveries(found)
            cls.keys[count] = flow.keys_by_partition(found)

            def consume(index, count=count, topic=topic):
                config = cls.config(SIMULATION, f"p{count}-{index}", topic)
                run_stream(cls.spark, config)
                return config

            cls.measure(f"stream:p{count}", consume, cls.logical_state, "stream")
            cls.throughput[f"p{count}"] = {
                "delivered": delivered,
                "kafka_read": flow.throughput(delivered, polls[1:]),
                "spark": flow.throughput(
                    delivered, cls.measurements[f"stream:p{count}"]["seconds"])}
        first, last = PARTITIONS
        cls.compare("partitions", f"kafka_read:p{first}", f"kafka_read:p{last}")
        cls.compare("partitions", f"stream:p{first}", f"stream:p{last}")
        cls.live = jobs.follow(
            cls.spark, cls.config(SIMULATION, "live"), cls.conn,
            lambda: cls.play(f014.PACE, 1), backlog_sessions=simulations)

    @staticmethod
    def by_key(messages):
        found = {}
        for message in messages:
            found.setdefault(message.key.decode(), []).append(message.value.decode())
        return found

    @staticmethod
    def logical_state(config):
        with open_ledger(config) as ledger:
            return ledger.logical_state()

    @classmethod
    def dataset_profile(cls):
        cls.volumes = {size: dataset.bronze_volume(data)
                       for size, data in cls.sizes.items()}
        cls.volume_reports = {
            size: dataset.volume_report(volume, cls.sized[size])
            for size, volume in cls.volumes.items()}
        # The fixture has no collection dates: one day is an assumption.
        cls.growth = dataset.growth(cls.first_files, cls.volumes["fixture"]["files"], 1)
        cls.rate = dataset.source_rate(
            list(read_table(cls.snapshot, "matches")), read_table(cls.snapshot, "events"))
        cls.variety = dataset.variety(cls.data)
        cls.coverage = dataset.coverage(cls.snapshot)

    @classmethod
    def finish(cls):
        tasks = []
        for path in sorted((cls.root / "spark-events").iterdir()):
            if path.is_file() and not path.name.startswith("."):
                with open(path, encoding="utf-8") as lines:
                    tasks += host.read_tasks(lines)
        cls.bottlenecks = {}
        for name, item in cls.measurements.items():
            if not name.startswith("spark:"):
                continue
            for run in item["runs"]:
                run["tasks"] = host.task_summary(tasks, run["started"], run["ended"])
            run = sorted(item["runs"], key=lambda run: run["seconds"])[1]
            # Tasks overlap on two cores, so their wall time is split by task time.
            found, total = run["tasks"], sum(run["tasks"]["task_s"].values())
            busy = max(run["seconds"] - found["driver_s"], 0)
            cls.bottlenecks[name] = bottleneck({"driver": found["driver_s"], **{
                kind: busy * seconds / total if total else 0
                for kind, seconds in found["task_s"].items()}})
        source = host.source_digest(ROOT, ["pipelines", "services", "apps", "db",
                                           "internal", "benchmarks"])
        path = save_results(cls.root / "results/f014.json", {
            "environment": {
                **cls.environment, "source": source, "seed": None,
                "snapshot_id": cls.batches["S3"].manifest["snapshot_id"],
                "spark_startup_s": cls.startup_s,
                "command": "python -m unittest discover -s benchmarks "
                           "-p test_*.py -v"},
            "measurements": list(cls.measurements.values()),
            "comparisons": cls.comparisons, "bottlenecks": cls.bottlenecks,
            "storage": cls.storage["variants"],
            "volume": {"sizes": cls.volume_reports, "growth": cls.growth},
            "variety": cls.variety, "coverage": cls.coverage,
            "publish": {f"{speed}x": runs for speed, runs in cls.delivery.items()},
            "throughput": cls.throughput,
            "not_run": {
                "collector_pairs_per_hour": not_run(
                    "needs live calls, which TASK-014 does not allow"),
                "real_snapshot": not_run("no permitted snapshot in the offline runtime"),
                "commit_sha": not_run(
                    "no Git metadata in the container, see source")}})
        cls.results = load_results(path)

    # AC1

    def assert_equal_layers(self, topic, layers):
        found = reconcile.reconcile(layers)
        evidence(topic, equal=found["equal"], differences=found["differences"],
                 layers=found["layers"])
        self.assertTrue(found["equal"], found["differences"])

    def test_ac1_bronze_to_dashboard(self):
        oracle = f014.expected()
        self.assert_equal_layers("AC1 S1", {"oracle": oracle, **self.layers_s1})
        self.assert_equal_layers("AC1 S3", {
            "oracle": {**oracle, f014.LATE: f014.late_facts(15)}, **self.layers_s3})
        for name, (gold, dashboard) in (("S1", self.pages_s1), ("S3", self.pages_s3)):
            evidence("AC1 dashboard " + name, expected=gold, actual=dashboard)
            self.assertEqual(gold, dashboard)
        for batch in self.batches.values():
            self.assertTrue(batch.manifest["parity"]["equal"])
        self.assertEqual(set(self.batches["S3"].manifest["parity"]["tables"]),
                         set(SCHEMAS))

    def test_ac1_path_a_with_failures_and_repeated_delivery(self):
        self.assert_equal_layers("AC1 path A", self.layers_a)
        self.assertEqual([r["status"] for r in self.live_reports], ["complete"] * 2)
        # 3 events and 2 controls, sent twice. A retry of the publisher may add more.
        self.assertGreaterEqual(len(self.live_messages), 10)
        self.assertEqual(self.live_duplicates, len(self.live_messages) - 5)
        # An interrupted publication changes nothing, a repeated one neither.
        self.assertEqual(len(self.failed_states), 3)
        self.assertEqual(self.failed_states[1:], self.failed_states[:1] * 2)
        states = self.states
        self.assertEqual(states["S1 again"], states["S1"])
        self.assertEqual(states["recent failed"], states["S1"])
        self.assertEqual(states["recent again"], states["recent"])
        base = sum(facts["damage"] for facts in f014.expected().values())
        count = len(f014.expected())
        want = {"S1": (count, base), "recent": (count + 1, base + 20),
                "S2": (count + 1, base + 20), "pending": (count + 1, base + 20),
                "S3": (count + 1, base + 15)}
        actual = {name: (states[name]["match_count"], states[name]["damage"])
                  for name in want}
        evidence("AC1 F010", expected=want, actual=actual,
                 broker_restart_s=self.broker_restart_s)
        self.assertEqual(actual, want)
        self.assertEqual((self.recent_after_s2, self.pending), ([], [1, 0]))

    def test_ac1_path_b_with_restart_and_repeated_delivery(self):
        self.assert_equal_layers("AC1 path B", self.layers_b)
        ids = [report["simulation_id"] for reports in self.replays
               for report in reports.values()]
        self.assertEqual(len(set(ids)), ROUNDS * len(REPLAYS))
        self.assertEqual(self.written,
                         [len(REPLAYS)] * ROUNDS + [ROUNDS * len(REPLAYS)] * 2)
        view = self.layers_b["dashboard"]
        damage = {name: [view[reports[name]["simulation_id"], "steam", name]["damage"]
                         for reports in self.replays] for name in ("f007", "f010")}
        evidence("AC1 replays", sessions=len(view), damage_by_session=damage,
                 canonical_before=self.states["S3"], canonical_after=self.states_b)
        self.assertEqual(damage, {"f007": [10] * ROUNDS, "f010": [15] * ROUNDS})
        self.assertEqual(list(self.states_b),
                         ["replay 1", "replay 2", "retry", "recovered"])
        for label, state in self.states_b.items():
            with self.subTest(label):
                self.assertEqual(state, self.states["S3"])
        # A retry with the same delivery keys, unlike a replay, adds nothing.
        self.assertEqual(sum(row["duplicates"] for row in self.straight_batches),
                         self.repeated)
        self.assertTrue(self.interrupted)
        self.assertEqual(self.restarted, self.straight)
        evidence("AC1 restart", equal=self.restarted == self.straight,
                 backlog_after_failure=self.backlog[0],
                 backlog_after_restart=self.backlog[1], catch_up_s=self.catch_up_s)
        self.assertGreater(self.backlog[0], 0)
        self.assertEqual(self.backlog[1], 0)
        self.assertIsNotNone(self.catch_up_s)

    def test_ac1_f008_order_and_pace(self):
        for reports in self.replays:
            report = reports["f008"]
            values = [json.loads(message.value) for message in self.messages
                      if json.loads(message.key)[0] == report["simulation_id"]]
            events = [value for value in values if "event_id" in value]
            due = [flow.epoch(value["simulation_time"]) for value in events]
            self.assertEqual([value["event_index"] for value in events], [1, 0, 2])
            for seconds, want in zip(due, (0, 6, 6)):
                self.assertAlmostEqual(seconds - due[0], want, places=3)
            self.assertEqual([row["event_index"] for row in report["rejects"]], [3])

    def test_ac1_f009_windows_of_every_session(self):  # CR-014-04
        self.assertEqual(len(set(self.f009)), ROUNDS * len(F009))
        self.assertGreater(self.repeated, 0)  # one of them was delivered again
        hits = {layer: [[facts.get((*key, index), {}).get("hits")
                         for index in range(2)] for key in self.f009]
                for layer, facts in self.windows.items()}
        want = [[1, 1]] * len(self.f009)
        evidence("AC1 F009 window hits", expected=want, actual=hits)
        for layer, found in hits.items():
            with self.subTest(layer):
                self.assertEqual(found, want)
        self.assert_equal_layers("AC1 F009 windows", self.windows)

    def test_ac1_f011_filters(self):  # CR-014-04
        want = f014.filtered_pages()
        for name, actual in (("S1", self.filtered_s1), ("S3", self.filtered_s3)):
            evidence("AC1 F011 " + name, expected=want, actual=actual)
            for wanted_map, page in want.items():
                with self.subTest(snapshot=name, map=wanted_map):
                    self.assertEqual(actual[wanted_map], page)

    def test_ac1_f012_and_f013(self):
        for detail in self.f012:
            session = detail.session
            self.assertEqual((session["alive_teams"], session["baseline_n"],
                              session["baseline_damage"]), (1, 1, 5))
        self.assertTrue(self.episode_parity["equal"], self.episode_parity)
        for name, (_, want) in f013().items():
            with self.subTest(name):
                rows = [row for row in self.reference_episodes.episodes
                        if row["match_id"] == name]
                self.assertEqual([outcome(row) for row in of_pair(rows)], want)

    # AC2

    def test_ac2_volume(self):
        small, large = self.volumes.values()
        evidence("AC2 growth", **self.growth)
        for size, report in self.volume_reports.items():
            evidence("AC2 volume " + size, **report)
            self.assertEqual(set(report["parquet"]["layers"]), {"silver", "gold"})
            self.assertGreater(report["parquet"]["json_over_parquet"], 0)
            # The volume belongs to the rows that both engines were measured on.
            silver = {table: {name: report["tables"][table][name]
                              for name in ("rows", "digest")} for table in SCHEMAS}
            for engine in ("reference", "spark"):
                self.assertEqual(digest_of(silver),
                                 self.measurements[f"{engine}:{size}"]["output"])
        self.assertEqual(self.results["volume"]["sizes"], self.volume_reports)
        rows = [report["tables"]["events"]["rows"]
                for report in self.volume_reports.values()]
        self.assertEqual(rows[1], COPIES * rows[0])
        self.assertEqual(large["events"], COPIES * small["events"])
        self.assertEqual(small["matches"], len(f014.expected()) + 1)
        self.assertGreater(self.growth["added_bytes"], 0)
        self.assertGreater(self.growth["shared_bytes"], 0)

    def test_ac2_velocity_separates_replay_network_and_processing(self):
        evidence("AC2 source rate", **self.rate)
        for speed, runs in self.delivery.items():
            evidence(f"AC2 publish {speed}x", runs=runs)
            for run in runs:
                self.assertAlmostEqual(run["scheduled_s"], 6 / speed)
                self.assertGreater(run["delivery_s"], 0)
                self.assertAlmostEqual(run["ack_per_s"] * run["elapsed_s"], 7)
        oracle = {**f014.expected(), f014.LATE: f014.late_facts(15)}
        distinct = ROUNDS * sum(oracle["steam", name]["events"] for name in REPLAYS) \
            + self.pace_sessions * oracle["steam", f014.PACE]["events"]
        for name, found in self.throughput.items():
            evidence("AC2 throughput " + name, expected_distinct_events=distinct,
                     **found)
            counts = found["delivered"]
            self.assertEqual(counts["distinct_events"], distinct)
            self.assertGreaterEqual(  # with the retry of F009
                counts["events"], distinct + oracle["steam", "f009"]["events"])
            self.assertGreater(counts["controls"], 0)
            self.assertEqual(counts["records"], counts["events"] + counts["controls"])
        evidence("AC2 lag", by_batch=self.straight_lag)
        evidence("AC2 latency", **{name: self.live[name] for name in (
            "events", "p50_s", "p95_s", "max_s", "catch_up_s")})
        self.assertGreater(self.rate["empty_seconds"], 0)
        self.assertEqual(set(self.straight_lag[max(self.straight_lag)].values()), {0})
        self.assertEqual(self.live["events"], self.live["report"]["sent_count"])
        self.assertLessEqual(self.live["p50_s"], self.live["p95_s"])

    def test_ac2_variety_and_coverage(self):
        evidence("AC2 variety", **{name: self.variety[name] for name in (
            "failed", "known_events", "unknown_events", "event_types")})
        # Field names with counts by type, never values.
        for name, item in self.variety["domains"].items():
            evidence("AC2 variety " + name, **item)
        evidence("AC2 coverage", **self.coverage)
        self.assertEqual(self.results["variety"], self.variety)
        self.assertEqual(
            self.variety["domains"]["combat"]["fields"]["damage"]["types"],
            {"int": self.variety["event_types"]["LogPlayerTakeDamage"]})
        self.assertEqual(set(self.variety["domains"]), set(dataset.DOMAINS))
        self.assertEqual(self.coverage["bot_signal"], "unknown_only")

    def test_ac2_resources(self):
        evidence("AC2 environment", **self.results["environment"])
        for name, item in self.measurements.items():
            if name.startswith(("reference:", "spark:")):
                evidence("AC2 resources " + name, runs=[
                    {"usage": run["usage"], "tasks": run.get("tasks")}
                    for run in item["runs"]])
                for run in item["runs"]:
                    self.assertGreater(run["usage"]["peak_rss_sum_bytes"], 0)
                    if "tasks" in run:
                        self.assertGreater(run["tasks"]["tasks"], 0)

    # AC3

    def test_ac3_one_factor_at_a_time(self):
        for item in self.comparisons:
            evidence("AC3 comparison", **item)
        self.assertEqual(
            [item["factor"] for item in self.comparisons],
            ["engine", "format"] * 2 + ["speed"] * 3 + ["partitions"] * 2)
        for item in self.storage["variants"]:
            evidence("AC3 codec", **item)
        self.assertEqual([item["codec"] for item in self.storage["variants"]],
                         ["snappy", "zstd"])
        evidence("AC3 partitions", keys=self.keys)
        one, several = (self.keys[count] for count in PARTITIONS)
        self.assertEqual((one["keys"], one["records"]),
                         (several["keys"], several["records"]))
        self.assertEqual(len(one["partitions"]), 1)

    # AC4

    def test_ac4_raw_runs_and_bottleneck(self):
        self.assertEqual(len(self.results["measurements"]), len(self.measurements))
        for item in self.results["measurements"]:
            evidence("AC4 runs", **{name: item[name] for name in (
                "name", "scope", "output", "warmup_s", "seconds", "median_s", "min_s",
                "max_s")})
        for name, item in self.bottlenecks.items():
            evidence("AC4 bottleneck " + name, **item)
        evidence("AC4 not run", **self.results["not_run"])
        self.assertEqual(set(self.bottlenecks), {f"spark:{size}" for size in self.sizes})


if __name__ == "__main__":
    unittest.main()
