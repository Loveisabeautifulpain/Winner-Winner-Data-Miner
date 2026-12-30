"""Unit tests of every transformation, with valid and invalid input. No services."""

import json
import tempfile
import unittest
from collections import namedtuple
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from benchmarks import dataset, f014, flow, host, kafka_io, reconcile, repeat
from benchmarks.repeat import BenchmarkError
from pipelines.normalize import normalize_snapshot, read_table
from pipelines.normalize.test_normalize import event, hit, match_document, put_pair

KEY = ("steam", "m1")


def measured(name, seconds, output="same", scope="s"):
    found = repeat.spread(seconds)
    return {"name": name, "scope": scope, "output": output, "warmup_s": [9.0],
            "seconds": found["values"], "median_s": found["median"],
            "min_s": found["min"], "max_s": found["max"], "runs": []}


class RepeatTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_every_run_is_kept_and_the_warm_up_is_apart(self):
        calls = []
        found, value = repeat.repeat(
            "x", lambda index: calls.append(index) or 7, output=lambda value: value)
        self.assertEqual((calls, value), ([0, 1, 2, 3], 7))
        self.assertEqual((len(found["warmup_s"]), len(found["seconds"])), (1, 3))
        self.assertEqual(found["median_s"], sorted(found["seconds"])[1])
        repeat.check_results({"environment": {}, "measurements": [found],
                              "not_run": {}})

    def test_changing_output_and_too_few_runs_are_refused(self):
        with self.assertRaises(BenchmarkError):
            repeat.repeat("x", lambda index: index, output=lambda value: value)
        for options in ({"repeats": 2}, {"warmup": 0}, {"repeats": True}):
            with self.subTest(options), self.assertRaises(ValueError):
                repeat.repeat("x", lambda index: 1, output=str, **options)

    def test_percentile_and_spread(self):
        self.assertEqual(repeat.percentile([4, 1, 3, 2], 50), 2)
        self.assertEqual(repeat.percentile([4, 1, 3, 2], 95), 4)
        for values, q in (([], 50), ([1], 0), ([1], 101)):
            with self.assertRaises(ValueError):
                repeat.percentile(values, q)
        with self.assertRaises(ValueError):
            repeat.spread([])

    def test_compare_checks_output_first_and_reports_a_slow_engine(self):
        fast, slow = measured("reference", [1, 2, 3]), measured("spark", [8, 10, 12])
        found = repeat.compare("engine", fast, slow)
        self.assertEqual((found["other_over_base"], found["conclusive"],
                          found["slower"]), (5, True, "spark"))
        found = repeat.compare("engine", fast, measured("spark", [3, 4, 5]))
        self.assertEqual((found["conclusive"], found["slower"]), (False, None))
        for other in (measured("spark", [1, 1, 1], output="other"),
                      measured("spark", [1, 1, 1], scope="other")):
            with self.assertRaises(BenchmarkError):
                repeat.compare("engine", fast, other)

    def test_bottleneck(self):
        found = repeat.bottleneck({"read": 1, "driver": 3})
        self.assertEqual((found["step"], found["share"]), ("driver", 0.75))
        self.assertIsNone(repeat.bottleneck({"read": 0})["share"])
        for steps in ({}, {"read": -1}, {"read": float("nan")}):
            with self.assertRaises(ValueError):
                repeat.bottleneck(steps)

    def test_results_need_raw_runs_and_stay_outside_git(self):
        good = {"environment": {}, "measurements": [measured("x", [1.0, 2.0, 3.0])],
                "not_run": {"collector": repeat.not_run("no live call")}}
        path = repeat.save_results(self.root / "out/results.json", good)
        self.assertEqual(repeat.load_results(path), good)
        with self.assertRaises(FileExistsError):
            repeat.save_results(path, good)
        self.assertEqual([p.name for p in path.parent.iterdir()], ["results.json"])
        for bad in ({}, {**good, "measurements": [measured("x", [1.0, 2.0])]},
                    {**good, "measurements": [
                        {**measured("x", [1.0, 2.0, 3.0]), "median_s": 1.0}]},
                    {**good, "not_run": {"collector": {"status": "NOT RUN"}}}):
            with self.assertRaises(BenchmarkError):
                repeat.check_results(bad)
        with self.assertRaises(ValueError):
            repeat.not_run("")
        (self.root / ".git").mkdir()
        with self.assertRaises(ValueError):
            repeat.save_results(self.root / "other.json", good)


class ReconcileTest(unittest.TestCase):
    def test_equal_layers_and_every_kind_of_difference(self):
        base = {KEY: {"events": 2, "hits": 1, "damage": Decimal(10)}}
        found = reconcile.reconcile({
            "bronze": {KEY: {"input": 3}}, "silver": base,
            "gold": {KEY: {"hits": 1, "damage": Decimal("10.000000000")}}})
        self.assertTrue(found["equal"], found["differences"])
        self.assertEqual(found["layers"]["silver"]["totals"]["damage"], 10)
        other = ("kakao", "m1")
        for layer, want in (
                ({KEY: {"events": 1}}, ("b", KEY, "events", 2, 1)),
                ({KEY: {"hits": None}}, ("b", KEY, "hits", 1, None)),
                ({}, ("b", KEY, "match", True, False)),
                ({KEY: {}, other: {}}, ("b", other, "match", False, True))):
            with self.subTest(want):
                found = reconcile.reconcile({"a": base, "b": layer})
                self.assertEqual(found["differences"], [want])
        for layers in ({"a": base}, {"a": base, "b": {KEY: {"typo": 1}}}):
            with self.assertRaises(ValueError):
                reconcile.reconcile(layers)

    def test_unknown_is_not_zero_and_rounding_is_half_up(self):
        self.assertEqual(reconcile.exact(0.0000000005), Decimal("1e-9"))
        self.assertIsNone(reconcile.exact(None))
        self.assertEqual(
            reconcile.totals({1: {"hits": None}, 2: {"hits": None}}), {"hits": None})

    def test_repeated_delivery_counts_once_and_sessions_need_a_choice(self):
        row = {"shard": "steam", "match_id": "m1"}
        self.assertEqual(reconcile.kafka_facts(
            [{**row, "event_id": "a"}, {**row, "event_id": "a"},
             {**row, "event_id": "b"}, {**row, "control_type": "MatchEnd"}]),
            {KEY: {"events": 2}})
        session = {**row, "event_count": 1, "hits": 0, "kills": 0, "damage": 0}
        self.assertEqual(reconcile.session_facts([session])[KEY]["events"], 1)
        with self.assertRaises(BenchmarkError):
            reconcile.session_facts([session, session])

    def test_two_replays_of_a_match_keep_their_own_facts(self):
        row = {"shard": "steam", "match_id": "m1"}
        sessions = [{**row, "simulation_id": name, "event_count": 2, "hits": 1,
                     "kills": 0, "damage": 15} for name in ("r1", "r2")]
        with self.assertRaises(BenchmarkError):
            reconcile.session_facts(sessions)
        ledger = reconcile.session_facts(sessions, by_session=True)
        self.assertEqual(set(ledger), {("r1", *KEY), ("r2", *KEY)})
        sent = [{**row, "simulation_id": name, "event_id": event}
                for name in ("r1", "r2") for event in ("a", "b", "b")]
        kafka = reconcile.kafka_facts(sent, by_session=True)
        self.assertTrue(reconcile.reconcile(
            {"kafka": kafka, "ledger": ledger})["equal"])
        # An event that only the second replay lost is found in that replay.
        lost = reconcile.kafka_facts(sent[:4], by_session=True)
        self.assertEqual(
            reconcile.reconcile({"ledger": ledger, "kafka": lost})["differences"],
            [("kafka", ("r2", *KEY), "events", 2, 1)])
        with self.assertRaises(BenchmarkError):
            reconcile.session_facts(sessions[:1] * 2, by_session=True)

    def test_windows_find_a_hit_in_the_wrong_window(self):  # CR-014-04
        session = {"simulation_id": "r1", "shard": "steam", "match_id": "f009"}

        def ledger(first, second):
            rows = [(0, "events", 2, None), (1, "events", 3, None),
                    (1, "kills", 1, None), (0, "hits", first, Decimal(10 * first)),
                    (1, "hits", second, Decimal(10 * second))]
            return reconcile.ledger_window_facts(
                {**session, "window_index": index, "metric": metric, "n": n,
                 "value": value} for index, metric, n, value in rows if n)

        oracle = {("r1", "steam", "f009", index): facts
                  for index, facts in enumerate(f014.window_oracle())}
        self.assertEqual(ledger(1, 1), oracle)
        wrong = ledger(2, 0)
        self.assertEqual(reconcile.totals(wrong), reconcile.totals(oracle))
        found = reconcile.reconcile({"oracle": oracle, "wrong": wrong})
        self.assertEqual({(key[-1], name, want, actual) for _, key, name, want, actual
                          in found["differences"]},
                         {(0, "hits", 1, 2), (1, "hits", 1, 0),
                          (0, "damage", 10, 20), (1, "damage", 10, 0)})
        with self.assertRaises(ValueError):
            reconcile.ledger_window_facts([{**session, "metric": "typo"}])

    def test_windows_are_summed_over_phases_and_keep_unknown(self):
        row = {"simulation_id": "r1", "shard": "steam", "match_id": "m1",
               "window_index": 0, "events": 2, "hits": 1, "kills": 0, "damage": 5}
        key = ("r1", *KEY, 0)
        self.assertEqual(reconcile.window_facts([row, row])[key], {
            "events": 4, "hits": 2, "kills": 0, "damage": 10})
        unknown = {**row, "hits": None, "kills": None, "damage": None}
        self.assertEqual(reconcile.window_facts([unknown, unknown])[key], {
            "events": 4, "hits": None, "kills": None, "damage": None})

    def test_filtered_page(self):  # CR-014-04
        def pages(count, state, points=(), stats=None):
            charts = {"damage_by_distance": SimpleNamespace(state=state, points=points)}
            page = SimpleNamespace(match_count=count, charts=charts, stats=stats or {})
            return page, page

        want = f014.filtered_pages()
        players = {"players": SimpleNamespace(value=2, missing=0)}
        one = pages(1, "ok", ({"numerator": 10.0},), players)
        self.assertEqual(reconcile.filtered_page(*one), want["MapOne"])
        self.assertEqual(reconcile.filtered_page(*pages(0, "empty")), want["MapMissing"])
        # Pages that ignore the filter show both matches of F007.
        both = pages(2, "ok", ({"numerator": 30.0},), players)
        for name in ("MapOne", "MapMissing"):
            self.assertNotEqual(reconcile.filtered_page(*both), want[name])


class DatasetTest(unittest.TestCase):
    """F014 in Bronze and through the reference. Read by every test."""

    @classmethod
    def setUpClass(cls):
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.root = Path(temporary.name)
        cls.data = cls.root / "data"
        f014.build(cls.data)
        cls.snapshot = normalize_snapshot(cls.data, cls.root / "silver").path
        cls.tables = {name: list(read_table(cls.snapshot, name)) for name in (
            "matches", "participants", "events", "kill_events", "rejects")}
        cls.volume = dataset.bronze_volume(cls.data)

    def test_oracle_equals_bronze_and_the_reference(self):
        found = reconcile.reconcile({
            "oracle": f014.expected(),
            "bronze": reconcile.bronze_facts(self.volume["inputs"]),
            "reference": reconcile.silver_facts(**self.tables)})
        self.assertTrue(found["equal"], found["differences"])

    def test_a_lost_event_is_found(self):
        events = [row for row in self.tables["events"]
                  if (row["match_id"], row["event_index"]) != (f014.PACE, 1)]
        found = reconcile.reconcile({
            "oracle": f014.expected(),
            "broken": reconcile.silver_facts(**{**self.tables, "events": events})})
        self.assertEqual({(key, name) for _, key, name, _, _ in found["differences"]}, {
            (("steam", f014.PACE), name)
            for name in ("input", "events", "hits", "damage")})

    def test_volume_counts_shared_files_once(self):
        self.assertEqual((self.volume["matches"], self.volume["failed"]),
                         (len(f014.expected()), 1))
        self.assertEqual(self.volume["events"], sum(
            facts["input"] for facts in f014.expected().values()))
        self.assertLess(self.volume["unique_bytes"],
                        sum(self.volume["json_bytes"].values()))
        self.assertEqual(dataset.growth({"a": 5}, {"a": 5, "b": 6}, 2), {
            "added_bytes": 6, "shared_bytes": 5, "days": 2, "bytes_per_day": 3})
        for days in (0, -1, float("nan")):
            with self.assertRaises(ValueError):
                dataset.growth({}, {}, days)

    def test_batch_volume(self):
        manifest = {"reference_json_bytes": 300, "files": {
            "silver/events/a.parquet": {"bytes": 60},
            "silver/matches/a.parquet": {"bytes": 40},
            "gold/contributions/a.parquet": {"bytes": 7}}}
        found = dataset.batch_volume(manifest)
        self.assertEqual(found["layers"]["silver"], {
            "bytes": 100, "files": 2, "median_file_bytes": 40})
        self.assertEqual(found["json_over_parquet"], 3)
        self.assertIsNone(dataset.batch_volume(
            {"reference_json_bytes": 1, "files": {}})["json_over_parquet"])
        entry = {"rows": 2, "digest": "d", "files": 1, "bytes": 60}
        manifest |= {"snapshot_id": "s", "codec": "snappy", "layout": "month",
                     "tables": {"events": {**entry, "other": 1}}}
        report = dataset.volume_report(self.volume, manifest)
        self.assertEqual((report["parquet"], report["tables"]),
                         (found, {"events": entry}))
        self.assertEqual(report["bronze"]["events"], self.volume["events"])
        self.assertNotIn(f014.PACE, json.dumps(report))  # no match IDs
        with self.assertRaises(KeyError):
            dataset.volume_report(self.volume, {**manifest, "tables": {"events": {}}})

    def test_source_rate_has_empty_seconds_and_needs_bounds(self):
        matches = [row for row in self.tables["matches"]
                   if row["match_id"] in (f014.PACE, "f008")]
        found = dataset.source_rate(matches, self.tables["events"])
        self.assertEqual((found["matches"], found["matches_without_bounds"]), (1, 1))
        self.assertEqual((found["seconds"], found["events"], found["histogram"]),
                         (7, 7, {1: 7}))
        base = {"shard": "steam", "match_id": "m"}
        match = {**base, "start_at": "2026-12-01T00:00:00.5Z",
                 "end_at": "2026-12-01T00:00:03Z"}
        rows = [{**base, "event_at": f"2026-12-01T00:00:{second}Z"}
                for second in ("00.4", "00.5", "00.9", "03", "03.1")]
        found = dataset.source_rate([match], rows)
        self.assertEqual((found["histogram"], found["empty_seconds"],
                          found["events_outside"]), ({0: 2, 1: 1, 2: 1}, 2, 2))
        reversed_ = {**match, "start_at": match["end_at"], "end_at": match["start_at"]}
        self.assertIsNone(dataset.source_rate([reversed_], rows)["max"])

    def test_variety_by_domain(self):
        found = dataset.variety(self.data)
        self.assertEqual(set(found["domains"]), set(dataset.DOMAINS))
        combat = found["domains"]["combat"]
        self.assertEqual(combat["fields"]["_D"]["null"], 1)
        self.assertEqual(combat["fields"]["damage"]["types"], {"int": sum(
            n for name, n in found["event_types"].items()
            if name == "LogPlayerTakeDamage")})
        self.assertEqual(found["domains"]["vehicle"], {"rows": 0, "reason": "no_rows"})
        self.assertEqual(found["failed"], 1)
        self.assertNotIn("account.t", json.dumps(found))
        self.assertNotIn("SECRET_NAME", json.dumps(found))
        for name, want in {
                "LogItemEquip": "equipment", "LogItemPickup": "inventory",
                "LogWheelDestroy": "vehicle", "LogPhaseChange": "zone",
                "LogPlayerPosition": "position", "LogNew": "other"}.items():
            self.assertEqual(dataset.domain_of(name), want)

    def test_unknown_event_types_and_values(self):
        put_pair(self.root / "odd", telemetry=[
            event("LogNew", 1, mode="Unknown", items=[1, None]), 5])
        found = dataset.variety(self.root / "odd")
        self.assertEqual((found["known_events"], found["unknown_events"]), (0, 2))
        fields = found["domains"]["other"]["fields"]
        self.assertEqual((fields["mode"]["unknown"], fields["items[]"]["null"],
                          fields["items[]"]["present"]), (1, 1, 1))

    def test_coverage_by_mode(self):
        found = dataset.coverage(self.snapshot)
        self.assertEqual(found["bot_signal"], "unknown_only")
        self.assertEqual({row["mode"] for row in found["participants"]},
                         {"squad", "squad-fpp"})
        people = found["participants"]
        self.assertEqual(sum(row["rows"] - row["player_key"] for row in people), 1)
        for row in found["features"]:
            self.assertLessEqual(row["accepted"], row["input"])
            if not row["input"]:
                self.assertIsNone(row["rate"])

    def test_replicated_load_has_its_own_namespace(self):
        found = dataset.replicate(self.data, self.root / "load", 2, "copy")
        self.assertEqual((found["matches"], found["skipped"]),
                         (2 * len(f014.expected()), 1))
        load = dataset.bronze_volume(self.root / "load")
        self.assertEqual((load["events"], load["failed"]),
                         (2 * self.volume["events"], 0))
        self.assertTrue(all(name.startswith("copy-") for _, name in load["inputs"]))
        self.assertEqual(load["inputs"].keys() & self.volume["inputs"].keys(), set())
        for output, copies, namespace in (
                ("load", 1, "copy"), ("data", 1, "copy"), ("data/x", 1, "copy"),
                ("new", 0, "copy"), ("new", 1, "../copy")):
            with self.subTest(output), self.assertRaises(ValueError):
                dataset.replicate(self.data, self.root / output, copies, namespace)
        put_pair(self.root / "bad", changes={"telemetry_sha256": "0" * 64})
        with self.assertRaises(BenchmarkError):
            dataset.replicate(self.root / "bad", self.root / "none", 1, "copy")


class FlowTest(unittest.TestCase):
    START, END = "2026-12-01T00:00:00Z", "2026-12-01T00:00:06Z"

    def test_replay_wait_is_not_delivery(self):
        report = {"status": "complete", "playback_speed": 5, "sent_count": 4,
                  "elapsed_seconds": 1.7}
        found = flow.replay_time(report, self.START, self.END)
        self.assertAlmostEqual(found["scheduled_s"], 1.2)
        self.assertAlmostEqual(found["delivery_s"], 0.5)
        # CR-014-01: 4 events in 1.7 s of wall time, whatever the schedule was.
        self.assertAlmostEqual(found["ack_per_s"], 2.353, places=3)
        live = flow.replay_time({**report, "playback_speed": 0}, self.START, self.END)
        self.assertEqual((live["speed"], live["scheduled_s"]), (None, 0))
        self.assertEqual(live["ack_per_s"], found["ack_per_s"])
        self.assertIsNone(flow.replay_time(
            {**report, "elapsed_seconds": 0}, self.START, self.END)["ack_per_s"])
        with self.assertRaises(BenchmarkError):
            flow.replay_time({**report, "status": "failed"}, self.START, self.END)
        with self.assertRaises(ValueError):
            flow.replay_time(report, self.END, self.START)
        with self.assertRaises(ValueError):
            flow.epoch("2026-12-01T00:00:00")

    def test_controls_are_not_events(self):
        message = namedtuple("Message", "key value")
        session = [message(b"a", json.dumps({"event_id": str(n)}).encode())
                   for n in range(7)]
        session += [message(b"a", json.dumps({"control_type": name}).encode())
                    for name in ("MatchEnd", "StreamComplete")]
        counts = flow.count_deliveries(session)
        self.assertEqual(counts, {"records": 9, "controls": 2, "events": 7,
                                  "distinct_events": 7})
        self.assertEqual(flow.throughput(counts, [2, 1]), {
            "wall_s": [2, 1], "events_per_s": [3.5, 7], "records_per_s": [4.5, 9]})
        again = flow.count_deliveries(
            session + session[:1] + [session[0]._replace(key=b"b")])
        self.assertEqual((again["events"], again["distinct_events"]), (9, 8))
        with self.assertRaises(BenchmarkError):
            flow.count_deliveries([message(b"a", b"{}")])
        for seconds in ([], [0], [1, -1]):
            with self.subTest(seconds), self.assertRaises(ValueError):
                flow.throughput(counts, seconds)

    def test_latency(self):
        at = flow.epoch(self.START)
        found = flow.latency({1: self.START, 2: self.START}, {1: at + 1, 2: at + 3})
        self.assertEqual((found["p50_s"], found["p95_s"]), (1, 3))
        for ingested, visible in (({}, {}), ({1: self.START}, {}),
                                  ({1: self.START}, {1: at - 1})):
            with self.assertRaises(BenchmarkError):
                flow.latency(ingested, visible)

    def test_lag_and_backlog(self):
        rows = [{"batch_id": 0, "partition": 1, "lag": 4},
                {"batch_id": 0, "partition": 0, "lag": 0}]
        self.assertEqual(flow.lag_by_partition(rows), {0: {0: 0, 1: 4}})
        batches = [{"batch_id": 0, "rows": 5}, {"batch_id": 1, "rows": 3},
                   {"batch_id": 1, "rows": 3}]
        with tempfile.TemporaryDirectory() as root:
            self.assertEqual(flow.committed_batches(root), set())
            (Path(root) / "commits").mkdir()
            for name in ("0", ".0.crc"):
                (Path(root) / "commits" / name).touch()
            committed = flow.committed_batches(root)
        self.assertEqual(committed, {0})
        self.assertEqual(flow.uncommitted(batches, committed), 3)
        self.assertEqual(flow.uncommitted(batches, {0, 1}), 0)

    def test_keys_stay_in_one_partition(self):
        message = namedtuple("Message", "key partition")
        found = flow.keys_by_partition(
            [message(b"a", 0), message(b"a", 0), message(b"b", 2)])
        self.assertEqual((found["keys"], found["partitions"]), (2, {
            0: {"keys": 1, "records": 2}, 2: {"keys": 1, "records": 1}}))
        with self.assertRaises(BenchmarkError):
            flow.keys_by_partition([message(b"a", 0), message(b"a", 1)])

    def test_partition_rule_and_publisher_arguments(self):
        # FNV-1a of "a" is 0xE40C292C.
        self.assertEqual(kafka_io.partition_of(b"a", 1 << 32), 0xE40C292C)
        self.assertEqual(kafka_io.partition_of(b"a", 1), 0)
        with self.assertRaises(ValueError):
            kafka_io.partition_of(b"a", 0)
        for mode, speed in (("simulation", None), ("incremental", 5)):
            with self.assertRaises(ValueError):
                kafka_io.start_publisher("x", mode, "m", data_root="d",
                                         manifest_dir="m", broker="b", speed=speed)


class HostTest(unittest.TestCase):
    def test_environment_and_unavailable_values(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            found = host.environment(root, cgroup=root, proc=root,
                                     versions={"spark": "3"})
            self.assertEqual((found["limit_memory_max"], found["memory_bytes"]),
                             (host.UNAVAILABLE, host.UNAVAILABLE))
            (root / "memory.max").write_text("1024\n")
            (root / "meminfo").write_text("MemTotal: 2 kB\n")
            found = host.environment(root, cgroup=root, proc=root)
            self.assertEqual((found["limit_memory_max"], found["memory_bytes"]),
                             ("1024", 2048))

    def test_source_digest(self):
        with tempfile.TemporaryDirectory() as root:
            with self.assertRaises(BenchmarkError):
                host.source_digest(root, ["src"])
            path = Path(root) / "src/a.py"
            path.parent.mkdir()
            path.write_text("1")
            first = host.source_digest(root, ["src"])
            path.write_text("2")
            self.assertNotEqual(first, host.source_digest(root, ["src"]))

    def test_usage(self):
        with host.Usage(interval_s=0.01) as usage:
            sum(range(200000))
        self.assertGreaterEqual(usage.result["cpu_s"], 0)
        self.assertGreater(usage.result["peak_rss_sum_bytes"], 0)
        with self.assertRaises(ValueError):
            host.Usage(interval_s=0)

    def test_tasks_of_an_event_log(self):
        def line(start, end, **metrics):
            return json.dumps({
                "Event": "SparkListenerTaskEnd",
                "Task Info": {"Launch Time": start, "Finish Time": end},
                "Task Metrics": {"Executor Run Time": end - start, **metrics}})

        log = [json.dumps({"Event": "SparkListenerApplicationStart"}),
               line(1000, 2000, **{"Input Metrics": {"Bytes Read": 5}}),
               line(1500, 2500, **{"Shuffle Write Metrics": {
                   "Shuffle Bytes Written": 7}, "Disk Bytes Spilled": 2}),
               line(3000, 7000, **{"Output Metrics": {"Bytes Written": 9}}),
               line(9000, 9100)]
        found = host.task_summary(host.read_tasks(log), 1, 8)
        self.assertEqual(found["tasks"], 3)
        self.assertEqual(found["task_s"], {"read": 1, "process": 1, "write": 4})
        self.assertAlmostEqual(found["driver_s"], 1.5)
        self.assertEqual((found["shuffle_write_bytes"], found["spill_bytes"],
                          found["skew_p95"]), (7, 2, 4))
        empty = host.task_summary([], 1, 2)
        self.assertEqual((empty["driver_s"], empty["skew_p95"]), (1, None))
        with self.assertRaises(ValueError):
            host.task_summary([], 2, 1)
        for bad in ("{", json.dumps({"Event": "SparkListenerTaskEnd",
                                     "Task Metrics": {}})):
            with self.assertRaises(BenchmarkError):
                host.read_tasks([bad])


class FixtureTest(unittest.TestCase):
    def test_late_revision_changes_the_bytes_only_of_f010(self):
        with tempfile.TemporaryDirectory() as root:
            sizes = []
            for damage in (20, 15):
                f014.put_late(root, damage)
                sizes.append(dataset.bronze_volume(root)["files"])
            self.assertEqual(len(sizes[0].keys() & sizes[1].keys()), 1)
            put_pair(root, "m1", telemetry=[hit(1, 1, 2, 0)],
                     document=match_document("m1"))
            self.assertEqual(dataset.bronze_volume(root, [f014.LATE])["matches"], 1)


if __name__ == "__main__":
    unittest.main()
