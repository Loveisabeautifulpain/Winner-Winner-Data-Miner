"""Spark episodes against the reference, on synthetic data only (F013)."""

import dataclasses
import os
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from pipelines.episodes import THIRD_PARTY, TIME_BASELINE, detect_snapshot
from pipelines.episodes.test_episodes import fixture
from pipelines.normalize import normalize_snapshot
from pipelines.spark import BatchError, run_batch, verify_batch
from pipelines.spark.episodes import (
    _sources,
    compare_cohorts,
    compare_reference,
    run_episodes,
)


class EpisodeBatchTest(unittest.TestCase):
    """One TASK-007 batch and one episode batch, shared by every test."""

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[2]") \
            .appName("wwdm-test") \
            .config("spark.ui.showConsoleProgress", "false").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.root = Path(temporary.name)
        data = cls.root / "data"
        fixture(data)
        snapshot = normalize_snapshot(data, cls.root / "silver").path
        cls.reference = detect_snapshot(snapshot, cls.root / "runs")
        cls.batch = run_batch(cls.spark, data, snapshot, cls.root / "batches",
                              cut_partitions=3)
        cls.out = cls.root / "episodes"
        cls.found = run_episodes(cls.spark, cls.batch.path, cls.out)
        cls.cohorts = compare_cohorts(cls.spark, cls.batch.path, cls.found.path)

    def test_spark_equals_the_reference(self):
        result = compare_reference(self.spark, self.found.path, self.reference)
        print("\nPARITY", result, flush=True)
        self.assertTrue(result["equal"], result)
        self.assertEqual(result["tables"]["episodes"]["actual"],
                         len(self.reference.episodes))
        self.assertGreater(len(self.reference.episodes), 0)

    def test_a_difference_is_found(self):
        changed = [dict(row) for row in self.reference.episodes]
        changed[0]["evidence_indices"] = [99]
        changed.pop()
        run = dataclasses.replace(self.reference, episodes=changed)
        result = compare_reference(self.spark, self.found.path, run)
        part = result["tables"]["episodes"]
        self.assertFalse(result["equal"])
        self.assertEqual((part["missing"], part["extra"], part["changed"]),
                         (0, 1, 1))

    def test_rerun_with_other_partitions_is_reused(self):
        again = run_episodes(self.spark, self.batch.path, self.out, partitions=3)
        self.assertTrue(again.reused)
        self.assertEqual(again.manifest, self.found.manifest)
        self.assertEqual(os.listdir(self.out), [self.found.batch_id])
        self.assertEqual(verify_batch(self.batch.path), self.batch.manifest)

    def test_bad_arguments(self):
        for options in ({"partitions": 0}, {"codec": "gzip"}):
            with self.assertRaises(ValueError):
                run_episodes(self.spark, self.batch.path, self.out, **options)
        with self.assertRaises(ValueError):
            run_episodes(self.spark, self.batch.path, self.batch.path / "x")
        with self.assertRaises(BatchError):
            compare_cohorts(self.spark, self.batch.path, self.batch.path)

    def test_rate_by_map(self):
        rows = {(r["shard"], r["map"], r["rule_version"]): r
                for r in self.cohorts["third_party_by_map"]}
        # S05: A-B is distant and A-C has no entry.
        self.assertEqual(
            [(rows["steam", "Savage_Main", version]["episode_count"],
              rows["steam", "Savage_Main", version]["candidate_rate"])
             for version in (THIRD_PARTY, TIME_BASELINE)], [(2, 0.0), (2, 0.5)])
        public = rows["steam", "Example", THIRD_PARTY]
        # The empty match is eligible but has no episode. The duo match is neither.
        self.assertEqual((public["eligible_match_count"], public["match_count"]),
                         (17, 16))

    def test_density_damage_and_bots(self):
        row, = [r for r in self.cohorts["hits_per_minute_by_phase"]
                if (r["shard"], r["phase"]) == ("tournament", "*")]
        self.assertEqual((row["observed_hits"], row["observed_s"],
                          row["hits_per_minute"]), (3, 90.0, 2.0))
        damage = {r["dimension"]: (r["match_count"], r["hits"], r["damage_per_hit"])
                  for r in self.cohorts["damage_by_distance"]
                  if r["shard"] == "tournament"}
        # Attackers stand at x = 0, victims at 0, 30 and 90.
        self.assertEqual(damage, {"[0,10)": (1, 1, 10.0), "[25,50)": (1, 1, 10.0),
                                  "[50,100)": (1, 1, 10.0)})
        bots = self.cohorts["bot_cohorts"]
        self.assertEqual((bots["status"], bots["reason"]),
                         ("NOT RUN", "no_verified_bot_signal"))
        self.assertEqual({r["dimension"] for r in bots["hits_by_kind"]}, {"unknown"})

    def test_tournament_against_public(self):
        # CR-013-02: Silver has no tournament_id and no game version.
        found = self.cohorts["tournament_vs_public"]
        self.assertEqual((found["status"], found["reason"], found["pairs"]),
                         ("NOT RUN", "unsupported_no_tournament_link", []))
        cup, = found["sources"]["tournament"]
        public, = [row for row in found["sources"]["public"]
                   if (row["map"], row["mode"]) == ("Example", "squad")]
        left, right = (row["third_party"][THIRD_PARTY] for row in (cup, public))
        self.assertEqual((left["eligible_match_count"], left["episode_count"],
                          left["candidate_rate"]), (1, 2, 0.5))
        self.assertEqual(right["eligible_match_count"], 17)

        linked = {**cup, "tournament_id": "cup1"}
        known = {**linked, "game_version": "v1"}
        for rows, reason in (
                ([], "no_tournament_matches"),
                ([cup], "no_public_matches"),
                ([{**cup, "map": "Other"}, public], "no_common_map_and_mode"),
                ([linked, public], "unsupported_game_version_not_verified"),
                ([known, {**public, "game_version": "v2"}],
                 "unsupported_game_version_not_verified")):
            with self.subTest(reason):
                result = _sources([], rows)
                self.assertEqual((result["status"], result["reason"],
                                  result["pairs"]), ("NOT RUN", reason, []))
        result = _sources([], [known, {**public, "game_version": "v1"}])
        pair, = result["pairs"]
        self.assertEqual((result["status"], result["reason"], pair["map"],
                          pair["tournament"]["tournament_id"]),
                         ("MEASURED", None, "Example", "cup1"))


if __name__ == "__main__":
    unittest.main()
