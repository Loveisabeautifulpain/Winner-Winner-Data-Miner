"""Unit tests on synthetic data only, on a local[2] Spark."""

import json
import os
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest import mock

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipelines.normalize import SCHEMAS, normalize_snapshot, player_key
from pipelines.normalize.test_normalize import (
    A,
    B,
    C,
    event,
    hit,
    match_document,
    person,
    put_pair,
)
from pipelines.spark import (
    GOLD_SCHEMAS,
    METRICS,
    UNAVAILABLE_METRICS,
    BatchError,
    compare_silver,
    compare_storage,
    read_batch_table,
    run_batch,
    verify_batch,
)
from pipelines.spark import batch as batch_module
from pipelines.spark import gold
from pipelines.spark.contract import bin_sql, micros_sql, order_sql
from pipelines.spark.lake import open_session, publish, versions
from pipelines.spark.parity import compare_frames, load_reference
from pipelines.spark.silver import RAW_SCHEMA, read_bronze, split_array

SAVAGE = {"map": "Savage_Main", "mode": "squad"}
EXAMPLE = {"map": "Example", "mode": "squad-fpp"}
TOTAL = {"map": "*", "mode": "*", "phase": "*"}


def f007(root):
    """Two shards with the same match ID and team IDs, damage 10 and 20."""
    put_pair(root, "m1", "steam", [hit(1, A, B, 0)])
    put_pair(root, "m1", "tournament", [hit(1, A, B, 0, damage=20)])


def rich_events():
    untimed = hit(20, A, B, 0)
    del untimed["_D"]
    return [
        hit(40, A, B, 30),
        event("LogMatchStart", 0),
        event("LogPhaseChange", 60, phase=1),
        hit(10, A, B, 5, damage=20),
        hit(40, B, A, 60, damage=0.1, damageCauserName="Other_C"),
        event("LogPlayerKillV2", 50, killer=person(A, 100),
              victim=person(C, 200), finisher=person(A),
              killerDamageInfo={"damageCauserName": "WeapHK416_C"}),
        event("LogMatchEnd", 90),
        hit(95, A, B, 0),  # after the end, so not in the observed time
        hit(41, A, B, 0, damageTypeCategory="Damage_BlueZone"),
        untimed,
    ]


def fixture(root):
    """F007 plus a second Steam match on another map and a corrupt pair."""
    f007(root)
    put_pair(root, "m2", "steam", rich_events(), match_document(
        "m2", mapName="Savage_Main", gameMode="squad",
        createdAt="2026-11-30T23:59:59Z"))
    put_pair(root, "bad", "steam")
    path = Path(root) / "bronze/telemetry/steam/bad.json"
    path.write_bytes(path.read_bytes().replace(b"10", b"11"))


class SplitTest(unittest.TestCase):
    def test_elements_keep_their_source_text(self):
        raw = ' [ {"a" : 1e400, "b":"\\ud83d,]é"} , 7,[1, 2] ,null] \n'.encode()
        items = split_array(raw)
        self.assertEqual(items, ['{"a" : 1e400, "b":"\\ud83d,]é"}'.encode(),
                                 b"7", b"[1, 2]", b"null"])
        self.assertEqual(json.loads(b"[" + b",".join(items) + b"]"),
                         json.loads(raw))
        self.assertEqual(split_array(b"[ ]"), [])

    def test_anything_else_is_left_whole(self):
        for raw in (b"", b"{}", b"[1", b"[1 2]", b"[1,]", b"[,1]", b"[1]x",
                    b"[NaN]", b"[01]", b'["\xff"]', b"\xef\xbb\xbf[]"):
            with self.subTest(raw):
                self.assertIsNone(split_array(raw))


class SparkCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[2]") \
            .appName("wwdm-test") \
            .config("spark.ui.showConsoleProgress", "false").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.root = Path(temporary.name)


def silver_views(session, silver):
    """Register Silver and its fact views, and compute the costly ones once.

    A local checkpoint is used and not persist, because Spark drops the cached
    data of a view when the view is replaced.
    """
    gold.create_views(session, silver)
    gold._create_facts(session)
    views = {name: session.table(name).localCheckpoint()
             for name in ("hits", "kills", "density", "silver_facts")}
    for name, frame in views.items():
        frame.createOrReplaceTempView(name)
    return views


class SqlTest(SparkCase):
    def test_time_order_and_bins(self):
        session = open_session(self.spark, 2)
        frame = session.createDataFrame([
            (0, "2026-12-01T00:00:01Z"),
            (1, "2026-12-01T00:00:00.00000001Z"),
            (2, "2026-12-01T00:00:00Z"),
            (3, "2026-12-01T00:00:00.0000001Z"),
            (4, "2026-12-01T00:00:00.000Z"),
        ], "event_index long, event_at string")
        ordered = frame.orderBy(*[F.expr(name) for name in order_sql()]).collect()
        self.assertEqual([row["event_index"] for row in ordered], [2, 4, 1, 3, 0])
        row = session.sql(
            "SELECT {} AS us".format(micros_sql("'1970-01-01T00:00:01.2345678Z'"))
        ).first()
        self.assertEqual(row["us"], 1234567)
        bins = session.sql("SELECT x, {} AS bin FROM VALUES (0D), (9.9D), (10D), "
                           "(25D), (CAST(NULL AS DOUBLE)) AS t(x)".format(
                               bin_sql("x", (0, 10, 25)))).collect()
        self.assertEqual({r["x"]: r["bin"] for r in bins}, {
            0.0: "[0,10)", 9.9: "[0,10)", 10.0: "[10,25)", 25.0: "[25,inf)",
            None: "unknown"})


class BatchTest(SparkCase):
    """One published batch. Its tables are read and collected once.

    A test that replaces a view of the shared session must restore the views.
    """

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.data = cls.root / "data"
        fixture(cls.data)
        cls.reference = normalize_snapshot(cls.data, cls.root / "reference")
        cls.out = cls.root / "out"
        cls.batch = run_batch(cls.spark, cls.data, cls.reference.path, cls.out,
                              partitions=3, cut_partitions=5)
        cls.session = open_session(cls.spark, 2)
        cls.frames = {
            table: read_batch_table(cls.session, cls.batch.path, table)
            .localCheckpoint() for table in (*SCHEMAS, *GOLD_SCHEMAS)}
        cls.collected = {table: frame.collect()
                         for table, frame in cls.frames.items()}
        cls.facts = silver_views(cls.session, cls.silver())
        cls.restore()

    @classmethod
    def silver(cls):
        return {table: cls.frames[table] for table in SCHEMAS}

    @classmethod
    def restore(cls):
        """Point every view at the shared tables again, without computing them."""
        gold.create_views(cls.session, cls.silver())
        for name, frame in cls.facts.items():
            frame.createOrReplaceTempView(name)
        for table in GOLD_SCHEMAS:
            cls.frames[table].createOrReplaceTempView(table)

    def build(self, silver, tables):
        """Gold tables of a changed Silver, as views until the test ends."""
        self.addCleanup(self.restore)
        silver_views(self.session, silver)
        built = {}
        for table in tables:
            built[table] = gold.shape(
                gold.BUILDERS[table](self.session), table).localCheckpoint()
            built[table].createOrReplaceTempView(table)
            if table == "contributions":
                gold.create_expanded(self.session)
        return built

    def refuses(self, table, frame, problem):
        """Run only the check of one table, on a changed copy of it.

        The changed view stays, so the test must restore the views at its end.
        """
        frame.createOrReplaceTempView(table)
        with self.assertRaisesRegex(
                BatchError, f"{table} differs from Silver.*{problem}"):
            if table == "contributions":
                gold._check_values(self.session)
            else:
                gold._check_table(self.session, table)

    def rows(self, table, **where):
        return [row for row in self.collected[table]
                if all(row[name] == value for name, value in where.items())]

    def one(self, table, **where):
        rows = self.rows(table, **where)
        self.assertEqual(len(rows), 1, (table, where))
        return rows[0]

    # AC1

    def test_silver_equals_the_reference(self):
        parity = compare_silver(self.spark, self.batch.path, self.reference.path)
        self.assertEqual(parity, self.batch.manifest["parity"])
        self.assertTrue(parity["equal"])
        self.assertEqual(parity["order_mismatches"], 0)
        for table in SCHEMAS:
            rows = self.reference.manifest["outputs"][f"silver/{table}.jsonl"]["rows"]
            counts = parity["tables"][table]
            self.assertEqual((counts["expected"], counts["actual"]), (rows, rows))
        self.assertEqual(parity["tables"]["events"]["actual"], 11)

    def test_the_cut_splits_a_match(self):
        entries = load_reference(self.reference.path).entries
        raw = read_bronze(self.session, self.data, entries, 2)
        self.assertEqual(raw.schema, RAW_SCHEMA)
        parts = raw.repartition(5).where("match_id = 'm2'") \
            .select(F.spark_partition_id()).distinct().count()
        self.assertGreater(parts, 1)

    def test_parity_finds_every_kind_of_difference(self):
        reference = load_reference(self.reference.path)
        frames = self.silver()
        damage = frames["damage_events"]
        first = F.col("event_index") == 0
        steam = F.col("shard") == "steam"
        frames["damage_events"] = damage.where(~(first & ~steam)).withColumn(
            "damage", F.when(first & (F.col("match_id") == "m2"), 11.0)
            .otherwise(F.col("damage")))
        frames["teams"] = frames["teams"].union(frames["teams"].limit(1))
        frames["events"] = frames["events"].withColumn("event_at", F.when(
            first & (F.col("match_id") == "m2"), "2026-12-02T00:00:00Z")
            .otherwise(F.col("event_at")))
        found = compare_frames(self.session, frames, reference)
        self.assertFalse(found["equal"])
        self.assertGreater(found["order_mismatches"], 0)
        self.assertEqual((found["tables"]["damage_events"]["missing"],
                          found["tables"]["damage_events"]["changed"],
                          found["tables"]["damage_events"]["extra"]), (1, 1, 0))
        self.assertEqual(found["tables"]["teams"]["duplicates"], 1)

    def test_failed_pair_is_only_in_rejects_and_quality(self):
        for table in SCHEMAS:
            rows = self.rows(table, match_id="bad")
            self.assertEqual(len(rows), 1 if table in ("rejects", "quality") else 0)

    # AC2

    def test_f007_two_matches_and_no_kill(self):
        damage = {}
        for shard in ("steam", "tournament"):
            row = self.one("combat_statistics", shard=shard, phase="*", **EXAMPLE)
            damage[shard] = row["damage"]
            self.assertEqual((row["match_count"], row["hits"], row["kills"]),
                             (1, 1, 0))
            self.assertIsNone(row["hits_per_minute"])
            weapon = self.one("weapon_statistics", shard=shard, phase="*",
                              distance_bin="*", **EXAMPLE)
            self.assertEqual((weapon["hit_share"], weapon["known_kills"]), (1.0, 0))
            self.assertIsNone(weapon["kill_share"])
        self.assertEqual(damage, {"steam": 10.0, "tournament": 20.0})
        self.assertEqual(sum(damage.values()), 30.0)
        teams = self.rows("team_statistics", match_id="m1", team_id="1", phase="*")
        self.assertEqual({(t["shard"], t["damage"], t["rank"]) for t in teams},
                         {("steam", 10.0, 1), ("tournament", 20.0, 1)})

    def test_totals_count_matches_once(self):
        row = self.one("combat_statistics", shard="steam", **TOTAL)
        self.assertEqual((row["match_count"], row["hits"], row["damage"],
                          row["kills"], row["damage_per_hit"]),
                         (2, 5, 50.1, 1, 50.1 / 5))
        player = self.one("player_statistics", shard="steam",
                          player_key=player_key("steam", "account.t1"), **TOTAL)
        self.assertEqual((player["match_count"], player["damage"], player["kills"],
                          player["deaths"]), (2, 50.0, 1, 0))
        victim = self.one("player_statistics", shard="steam",
                          player_key=player_key("steam", "account.t3"), **TOTAL)
        self.assertEqual((victim["damage"], victim["kills"], victim["deaths"]),
                         (0.0, 0, 1))

    def test_rate_uses_observed_time_per_phase(self):
        want = {"unknown": (3, 3, 60.0, 3.0), "1": (1, 0, 30.0, 0.0),
                "*": (4, 3, 90.0, 2.0)}
        rows = self.rows("combat_statistics", shard="steam", **SAVAGE)
        self.assertEqual({r["phase"]: (r["hits"], r["observed_hits"],
                                       r["observed_s"], r["hits_per_minute"])
                          for r in rows}, want)

    def test_observed_bounds_keep_every_digit(self):
        silver = self.silver()
        changed = F.col("match_id") == "m2"
        for name, value in (("start_at", "2026-12-01T00:00:00.0000005Z"),
                            ("end_at", "2026-12-01T00:01:00Z")):
            silver["matches"] = silver["matches"].withColumn(
                name, F.when(changed, value).otherwise(F.col(name)))
        moved = F.col("event_at")
        for index, value in {
                0: "2026-12-01T00:00:00.0000004Z",  # just before the start
                3: "2026-12-01T00:00:00.00000050Z",  # at the start
                4: "2026-12-01T00:01:00.000Z",  # at the end
                7: "2026-12-01T00:01:00.0000001Z"}.items():  # just after the end
            moved = F.when(changed & (F.col("event_index") == index), value) \
                .otherwise(moved)
        silver["events"] = silver["events"].withColumn("event_at", moved)
        combat = self.build(
            silver, ("contributions", "combat_statistics"))["combat_statistics"]
        rows = combat.where("shard = 'steam' AND map = 'Savage_Main' "
                            "AND mode = 'squad'").collect()
        self.assertEqual({r["phase"]: (r["hits"], r["observed_hits"],
                                       r["observed_s"], r["hits_per_minute"])
                          for r in rows},
                         {"unknown": (3, 2, 60.0, 2.0), "1": (1, 0, None, None),
                          "*": (4, 2, 60.0, 2.0)})
        # The check from Silver has the same bounds and finds a wrong count.
        gold._check_values(self.session)
        gold._check_table(self.session, "combat_statistics")
        self.refuses("combat_statistics", combat.withColumn(
            "observed_hits", F.col("observed_hits") + 1), "observed_hits")

    def test_total_symbol_in_the_source_is_refused(self):
        self.addCleanup(self.restore)
        gold.check_silver(self.session)
        matches = self.frames["matches"]
        for name in ("map", "mode"):
            with self.subTest(name):
                matches.withColumn(name, F.when(
                    F.col("match_id") == "m2", "*").otherwise(F.col(name))) \
                    .createOrReplaceTempView("matches")
                with self.assertRaisesRegex(
                        BatchError, f"'{name}_equals_total_symbol', 'n': 1"):
                    gold.check_silver(self.session)

    def test_weapon_rows_and_shares(self):
        rows = {(r["weapon_id"], r["distance_bin"]): r for r in self.rows(
            "weapon_statistics", shard="steam", phase="*", **SAVAGE)}
        self.assertEqual({key: (r["hits"], r["kills"]) for key, r in rows.items()}, {
            ("WeapHK416_C", "[0,10)"): (2, 1),
            ("WeapHK416_C", "[25,50)"): (1, 0),
            ("WeapHK416_C", "*"): (3, 1),
            ("unknown", "[50,100)"): (1, 0),
            ("unknown", "*"): (1, 0)})
        known = rows["WeapHK416_C", "*"]
        self.assertEqual((known["hit_share"], known["kill_share"]), (1.0, 1.0))
        unknown = rows["unknown", "*"]
        self.assertIsNone(unknown["hit_share"])
        self.assertEqual((unknown["eligible_count"], unknown["missing_count"]),
                         (0, 1))

    def test_shares_of_the_snapshot_are_per_distance_bin(self):
        rows = {(r["weapon_id"], r["distance_bin"]): (
            r["known_hits"], r["hit_share"], r["known_kills"], r["kill_share"])
            for r in self.rows("weapon_statistics", shard="steam", phase="*",
                               **SAVAGE)}
        self.assertEqual(rows, {
            ("WeapHK416_C", "[0,10)"): (2, 1.0, 1, 1.0),
            ("WeapHK416_C", "[25,50)"): (1, 1.0, 0, None),
            ("WeapHK416_C", "*"): (3, 1.0, 1, 1.0),
            ("unknown", "[50,100)"): (0, None, 0, None),
            ("unknown", "*"): (3, None, 1, None)})

    def test_shares_with_several_weapons_and_unknowns(self):
        session = self.session
        facts = [
            ("weapon_hits", "A", "[0,10)", 3), ("weapon_hits", "B", "[0,10)", 1),
            ("weapon_hits", "A", "[10,25)", 2),
            ("weapon_hits", "unknown", "[10,25)", 5),
            ("weapon_hits", "unknown", "[25,50)", 4),
            ("weapon_hits", "A", "unknown", 1),
            ("weapon_kills", "B", "[0,10)", 1)]
        session.createDataFrame(
            [(1, "s", "steam", None, "steam", "m1", "Example", "squad", "*", True,
              *fact, Decimal(fact[-1])) for fact in facts],
            "schema_version int, snapshot_id string, source_type string, "
            "tournament_id string, shard string, match_id string, map string, "
            "mode string, phase string, roster_valid boolean, metric string, "
            "dimension string, subdimension string, n long, value decimal(38,9)"
        ).createOrReplaceTempView("expanded")
        rows = {(r["weapon_id"], r["distance_bin"]): (r["hit_share"],
                                                      r["kill_share"])
                for r in gold.weapon_statistics(session).collect()}
        self.assertEqual(rows, {
            ("A", "[0,10)"): (0.75, 0.0), ("B", "[0,10)"): (0.25, 1.0),
            ("A", "[10,25)"): (1.0, None), ("unknown", "[10,25)"): (None, None),
            ("unknown", "[25,50)"): (None, None), ("A", "unknown"): (1.0, None),
            ("A", "*"): (6 / 7, 0.0), ("B", "*"): (1 / 7, 1.0),
            ("unknown", "*"): (None, None)})

    def test_rerun_with_other_partitions_is_reused(self):
        again = run_batch(self.spark, self.data, self.reference.path, self.out,
                          partitions=1)
        self.assertTrue(again.reused)
        self.assertFalse(self.batch.reused)
        self.assertEqual(again.batch_id, self.batch.batch_id)
        self.assertEqual(again.manifest, self.batch.manifest)
        self.assertEqual(os.listdir(self.out), [self.batch.batch_id])

    # AC3

    def test_every_metric_has_contributions(self):
        rows = self.rows("contributions", match_id="m2")
        self.assertEqual({r["metric"] for r in rows},
                         set(METRICS) | set(UNAVAILABLE_METRICS))
        found = {}
        for row in rows:
            key = row["phase"], row["dimension"], row["subdimension"]
            found.setdefault(row["metric"], {})[key] = (row["n"], row["value"])
        self.assertEqual(found["combat_hits"], {
            ("unknown", "eligible", "*"): (3, Decimal("30.1")),
            ("1", "eligible", "*"): (1, Decimal(10)),
            ("unknown", "excluded", "*"): (1, Decimal(10))})
        self.assertEqual(found["combat_density"], {
            ("unknown", "observed", "*"): (3, Decimal(60)),
            ("1", "observed", "*"): (0, Decimal(30)),
            ("1", "unknown", "*"): (1, None)})
        self.assertEqual(found["survival"], {
            ("*", "[60,300)", "*"): (3, Decimal(180))})
        self.assertEqual(found["kill_location"], {
            ("unknown", "0:0", "*"): (1, None)})
        for metric in UNAVAILABLE_METRICS:
            self.assertEqual(found[metric], {("*", "*", "*"): (None, None)})

    def test_missing_rule_stays_unavailable(self):
        for row in self.rows("contributions"):
            missing = row["metric"] in UNAVAILABLE_METRICS
            self.assertEqual((row["status"], row["reason"]),
                             ("unavailable", "rule_not_run") if missing
                             else ("available", None))
        for row in self.rows("combat_statistics"):
            self.assertEqual(row["episode_status"], "unavailable")
            for name in ("rule_version", "episode_count", "candidate_count",
                         "negative_count", "ambiguous_count", "candidate_rate",
                         "coverage"):
                self.assertIsNone(row[name])
        self.assertEqual(self.rows("tournament_statistics"), [])
        self.assertEqual(
            self.batch.manifest["availability"]["tournament_statistics"]["reason"],
            "no_verified_tournament_link")

    def test_manifest_totals(self):
        totals = self.batch.manifest["totals"]
        self.assertEqual(totals["counts"], {
            "damage_events": 7, "deaths": 1, "hits": 6, "kills": 1, "matches": 3,
            "participants": 9, "teams": 9})
        self.assertEqual(Decimal(totals["damage"]), Decimal("70.1"))
        self.assertEqual(totals["rejected_events"], {"LogPlayerTakeDamage": 1})

    def test_reconciliation_refuses_a_wrong_total(self):
        self.addCleanup(self.restore)
        self.assertEqual(gold.reconcile(self.session),
                         self.batch.manifest["totals"])
        good = self.frames["contributions"]
        # The first is found per cohort, the second only by the check per match.
        for metric, column, problem in (
                ("team_kills", "n", "contributions differ from Silver.*team_kills"),
                ("survival", "value",
                 "contributions differs from Silver by match.*survival")):
            with self.subTest(metric):
                kind = good.schema[column].dataType
                good.withColumn(column, F.when(
                    F.col("metric") == metric, (F.col(column) + 1).cast(kind))
                    .otherwise(F.col(column))) \
                    .createOrReplaceTempView("contributions")
                with self.assertRaisesRegex(BatchError, problem):
                    gold.reconcile(self.session)

    def test_reconciliation_checks_every_table_by_itself(self):
        self.addCleanup(self.restore)
        frames = self.frames
        for table, columns in {
                "player_statistics": ("damage", "deaths", "match_count"),
                "team_statistics": ("damage", "kills", "rank", "match_count"),
                "weapon_statistics": ("damage", "hit_share", "known_hits"),
                "combat_statistics": ("observed_s", "match_count")}.items():
            for column in columns:
                with self.subTest(table=table, column=column):
                    self.refuses(table, frames[table].withColumn(
                        column, F.col(column) + 1), column)
        teams = frames["team_statistics"]
        self.refuses("team_statistics",
                     teams.where("team_id <> '1'"), "missing row")
        self.refuses("team_statistics", teams.union(
            teams.where("team_id = '1'").withColumn("team_id", F.lit("99"))),
            "extra row")

    def test_reconciliation_checks_linked_tournaments(self):
        silver = self.silver()
        silver["matches"] = silver["matches"].withColumn("tournament_id", F.when(
            F.col("shard") == "tournament", "t1"))
        linked = self.build(silver, gold.BUILDERS)["tournament_statistics"]
        for table in gold._EXPECTED:
            gold._check_table(self.session, table)
        # Three teams in phase "*" and the attacker in phase "unknown".
        self.assertEqual({(r["tournament_id"], r["match_id"], r["phase"],
                           r["team_id"], r["damage"]) for r in linked.collect()},
                         {("t1", "m1", "*", "1", 20.0), ("t1", "m1", "*", "2", 0.0),
                          ("t1", "m1", "*", "3", 0.0),
                          ("t1", "m1", "unknown", "1", 20.0)})
        self.refuses("tournament_statistics", linked.withColumn(
            "damage", F.col("damage") + 1), "damage")

    def test_wrong_statistics_are_not_published(self):
        """The whole batch once. Other wrong values are tested on the checks."""
        real = batch_module.write_table

        def wrong(frame, path, *args, **kwargs):
            if path.name == "team_statistics":
                frame = frame.withColumn("damage", F.when(
                    F.col("damage") > 0, float("nan")).otherwise(F.col("damage")))
            real(frame, path, *args, **kwargs)

        out = self.root / "wrong"
        with mock.patch.object(batch_module, "write_table", wrong):
            with self.assertRaisesRegex(
                    BatchError, "team_statistics differs from Silver.*damage"):
                run_batch(self.spark, self.data, self.reference.path, out)
        self.assertEqual(os.listdir(out), [])

    def test_reconciliation_checks_every_sum(self):
        silver = self.silver()
        # Match m2 has one survival of 120, one of 0 and one that is missing.
        silver["participants"] = silver["participants"].withColumn(
            "survival_s", F.when(F.col("match_id") != "m2", F.col("survival_s"))
            .when(F.col("participant_id") == "p1", 120.0)
            .when(F.col("participant_id") == "p2", 0.0))
        good = self.build(silver, ("contributions",))["contributions"]
        gold._check_values(self.session)
        rows = good.where("match_id = 'm2'").collect()
        found = {r["dimension"]: (r["n"], r["value"])
                 for r in rows if r["metric"] == "survival"}
        present = {(r["metric"], r["dimension"]) for r in rows}
        self.assertEqual(found, {"[60,300)": (1, Decimal(120)),
                                 "[0,60)": (1, Decimal(0)), "unknown": (1, None)})
        for metric, dimension, value in (
                ("survival", "[60,300)", "121"),
                ("survival", "[60,300)", "120.000000001"),
                ("survival", "[60,300)", None),
                ("survival", "[0,60)", None),
                ("survival", "unknown", "0"),
                ("combat_hits", "excluded", "11"),
                ("combat_density", "observed", "1"),
                ("combat_density", "unknown", "0")):
            with self.subTest(metric=metric, dimension=dimension, value=value):
                chosen = ((F.col("match_id") == "m2") & (F.col("metric") == metric)
                          & (F.col("dimension") == dimension))
                self.assertIn((metric, dimension), present)
                self.refuses("contributions", good.withColumn(
                    "value", F.when(chosen, F.lit(value).cast("decimal(38,9)"))
                    .otherwise(F.col("value"))), metric)

    def test_differs_refuses_values_that_are_not_finite(self):
        session = self.session
        nan, inf = float("nan"), float("inf")
        cases = [(10.0, 10.0, False), (10.0, 10.0 + 1e-9, False),
                 (10.0, 10.1, True), (None, None, False), (None, 0.0, True),
                 (0.0, None, True)]
        for bad in (nan, inf, -inf):
            cases += [(10.0, bad, True), (bad, 10.0, True), (bad, bad, True),
                      (None, bad, True), (bad, None, True)]
        for number, side in enumerate(("w", "g")):
            session.createDataFrame(
                [(index, case[number]) for index, case in enumerate(cases)],
                "id int, x double").createOrReplaceTempView(side)
        rows = session.sql(f"SELECT w.id, {gold._differs('x', 'double')} AS bad "
                           "FROM w JOIN g ON w.id = g.id").collect()
        self.assertEqual({row["id"]: row["bad"] for row in rows},
                         {index: case[2] for index, case in enumerate(cases)})

    def test_values_that_are_not_finite_are_refused(self):
        self.addCleanup(self.restore)
        for table, column in (("team_statistics", "damage"),
                              ("weapon_statistics", "hit_share")):
            for value in ("NaN", "Infinity", "-Infinity"):
                with self.subTest(table=table, column=column, value=value):
                    self.refuses(table, self.frames[table].withColumn(
                        column, F.when(F.col(column) > 0, float(value))
                        .otherwise(F.col(column))), column)

    # AC4

    def test_additional_file_is_refused_on_verify_and_rerun(self):
        listed = self.batch.manifest["files"]
        for table in ("gold/team_statistics/", "silver/events/"):
            source = self.batch.path / next(
                name for name in listed if name.startswith(table))
            for name in ("extra.bin", "extra.parquet", ".extra.crc", "_extra"):
                extra = source.with_name(name)
                with self.subTest(table=table, name=name):
                    extra.write_bytes(source.read_bytes())
                    try:
                        with self.assertRaises(BatchError):
                            verify_batch(self.batch.path)
                        # The step of a rerun that finds the existing batch.
                        with self.assertRaises(BatchError):
                            publish(self.root / "no-staging", self.batch.path,
                                    self.batch.manifest)
                    finally:
                        extra.unlink()
        self.assertEqual(verify_batch(self.batch.path), self.batch.manifest)
        self.assertEqual(os.listdir(self.out), [self.batch.batch_id])

    def test_storage_variants_on_one_snapshot(self):
        found = compare_storage(self.spark, self.batch.path, self.root / "work",
                                repeats=1)
        print("\nSTORAGE " + json.dumps(found, sort_keys=True), flush=True)
        self.assertEqual({(v["codec"], v["layout"]) for v in found["variants"]},
                         {("snappy", "month"), ("zstd", "month"),
                          ("snappy", "day"), ("zstd", "day")})
        self.assertEqual(found["query"], {
            "map": "Savage_Main", "mode": "squad",
            "dates": ["2026-11-30", "2026-11-30"]})
        for variant in found["variants"]:
            self.assertEqual(variant["rows"], 11)
            scans = variant["scans"]
            self.assertEqual((scans["dates"]["events"],
                              scans["map_mode"]["events"]), (9, 9))
            self.assertEqual(scans["map_mode"]["files_read"], variant["files"])
            self.assertLess(scans["dates"]["files_read"], variant["files"])
            self.assertGreater(variant["bytes"], scans["dates"]["bytes_read"])
            self.assertEqual(len(scans["dates"]["seconds"]), 1)
        self.assertEqual(os.listdir(self.root / "work"), [])

    def test_versions_are_recorded(self):
        found = versions(self.spark)
        self.assertEqual(self.batch.manifest["versions"], found)
        self.assertEqual(set(found), {"python", "java", "spark", "scala"})
        self.assertTrue(all(found.values()))

    def test_failed_write_publishes_nothing(self):
        real = batch_module.write_table

        def full(frame, path, *args, **kwargs):
            if path.name == "contributions":
                raise OSError("disk full")
            real(frame, path, *args, **kwargs)

        out = self.root / "full"
        with mock.patch.object(batch_module, "write_table", full):
            with self.assertRaises(OSError):
                run_batch(self.spark, self.data, self.reference.path, out)
        self.assertEqual(os.listdir(out), [])

    def test_changed_batch_is_detected(self):
        self.assertEqual(verify_batch(self.batch.path), self.batch.manifest)
        name = next(iter(self.batch.manifest["files"]))
        path = self.batch.path / name
        content = path.read_bytes()
        try:
            path.write_bytes(content + b"x")
            with self.assertRaises(BatchError):
                verify_batch(self.batch.path)
        finally:
            path.write_bytes(content)


class RefusalTest(SparkCase):
    def test_changed_bronze_is_refused(self):
        data = self.root / "changed"
        f007(data)
        reference = normalize_snapshot(data, self.root / "changed-reference")
        put_pair(data, "m1", "steam", [hit(1, A, B, 0, damage=11)])
        out = self.root / "changed-out"
        with self.assertRaises(BatchError):
            run_batch(self.spark, data, reference.path, out)
        self.assertEqual(os.listdir(out), [])

    def test_changed_reference_is_refused(self):
        data = self.root / "other"
        f007(data)
        reference = normalize_snapshot(data, self.root / "other-reference")
        path = reference.path / "silver/events.jsonl"
        path.write_bytes(path.read_bytes().replace(b"10.0", b"12.0"))
        out = self.root / "other-out"
        with self.assertRaisesRegex(BatchError, "checksum mismatch in events"):
            run_batch(self.spark, data, reference.path, out)
        self.assertFalse(out.exists())

    def test_total_symbol_is_not_published(self):
        data = self.root / "symbol"
        put_pair(data, "m1", "steam", [hit(1, A, B, 0)],
                 match_document(mapName="*", gameMode="*"))
        reference = normalize_snapshot(data, self.root / "symbol-reference")
        out = self.root / "symbol-out"
        with self.assertRaisesRegex(
                BatchError, "map_equals_total_symbol.*mode_equals_total_symbol"):
            run_batch(self.spark, data, reference.path, out)
        self.assertEqual(os.listdir(out), [])

    def test_bad_arguments(self):
        # Arguments are checked before any input is read.
        data, reference = self.root / "unread", self.root / "unread-reference"
        for options in ({"codec": "gzip"}, {"layout": "player"}, {"partitions": 0},
                        {"cut_partitions": 0}):
            with self.subTest(options), self.assertRaises(ValueError):
                run_batch(self.spark, data, reference, self.root / "bad",
                          **options)
        for output in (data / "bronze/x", reference / "x"):
            with self.subTest(output), self.assertRaises(ValueError):
                run_batch(self.spark, data, reference, output)


if __name__ == "__main__":
    unittest.main()
