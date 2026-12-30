"""Unit tests of benchmarks.real016 on synthetic data. Never reads a real snapshot."""

import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest import mock

from pyspark.sql import SparkSession

from benchmarks import real016
from benchmarks.real016 import RealDataError
from pipelines.normalize.test_normalize import (
    A,
    B,
    event,
    hit,
    match_document,
    person,
    put_pair,
)

URL = "https://telemetry.example/secret-file.json"


def document(name, *, url=URL, roster=True, **attributes):
    """A match with the asset reference that the collector follows."""
    found = match_document(name, (A, B), **attributes)
    found["data"]["relationships"] = {
        "assets": {"data": [{"type": "asset", "id": "asset-1"}]}}
    found["included"].append(
        {"type": "asset", "id": "asset-1", "attributes": {"URL": url}})
    if not roster:
        found["included"] = [
            item for item in found["included"] if item["type"] != "roster"]
    return found


def kill(second, killer, victim):
    return event("LogPlayerKillV2", second, killer=person(killer), victim=person(victim))


def build(root):
    """15 raw events in 3 matches: 1 rejected, 2 hits and 1 credited kill."""
    start, end = event("LogMatchStart", 0), event("LogMatchEnd", 60)
    put_pair(root, "secret-one", telemetry=[
        start, event("LogPhaseChange", 10, phase=1), hit(15, A, B, 30),
        hit(16, A, B, 30, damage=12.3456789012), kill(20, A, B), end,
        {**hit(17, A, B, 30), "_D": None}], document=document(
            "secret-one", mapName="MapOne"))
    put_pair(root, "secret-two", telemetry=[
        start, hit(5, A, B, 0, damageTypeCategory="Damage_BlueZone"),
        hit(6, A, B, 0, damage=0), kill(7, A, A), end], document=document(
            "secret-two", mapName="MapTwo", gameMode="solo-fpp"))
    # Without rosters its hits and kills are unknown, not 0.
    put_pair(root, "secret-three", telemetry=[start, hit(5, A, B, 0), end],
             document=document("secret-three", roster=False, mapName="MapTwo"))


class TemporaryRoot(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)


class BronzeTest(TemporaryRoot):
    def setUp(self):
        super().setUp()
        build(self.root)

    def path(self, kind, name="secret-one"):
        return self.root / "bronze" / kind / "steam" / (name + ".json")

    def assert_stops(self, code, n=1):
        """The run ends at Bronze and never uses Spark or the connection."""
        spark, conn = mock.MagicMock(), mock.MagicMock()
        with self.assertRaises(RealDataError) as caught:
            real016.validate(spark, conn, self.root, self.root / "work")
        self.assertEqual((caught.exception.stage, caught.exception.counts),
                         ("bronze", {code: n}))
        self.assertEqual((spark.mock_calls, conn.mock_calls), ([], []))
        self.assertFalse((self.root / "work").exists())
        for secret in ("secret", "https", str(self.root)):
            self.assertNotIn(secret, str(caught.exception))

    def test_good_pairs_are_counted(self):
        self.assertEqual(real016.read_bronze(self.root), {
            ("steam", "secret-one"): 7, ("steam", "secret-two"): 5,
            ("steam", "secret-three"): 3})

    def test_changed_bytes(self):
        path = self.path("telemetry")
        path.write_bytes(path.read_bytes().replace(b"10", b"11"))
        self.assert_stops("telemetry: telemetry_checksum_mismatch")

    def test_missing_file(self):
        self.path("matches").unlink()
        self.assert_stops("match: match_missing")

    def test_file_without_manifest(self):
        self.path("matches", "secret-four").write_bytes(b"{}")
        self.assert_stops("match: without_manifest")

    def test_manifest_schema(self):
        path = self.path("manifests")
        path.write_text(json.dumps({**json.loads(path.read_text()),
                                    "telemetry_verification": "file_name"}))
        self.assert_stops("manifest: manifest_invalid")

    def test_other_shard(self):
        put_pair(self.root, "secret-one", "kakao", document=document("secret-one"))
        self.assert_stops("manifest: unexpected_shard")

    def test_documents_with_good_checksums(self):
        two_urls = document("secret-one")
        two_urls["included"].append({"type": "asset", "id": "asset-1",
                                     "attributes": {"URL": URL + "2"}})
        known = [event("LogMatchStart", 0)]
        for code, telemetry, match in (
                ("match: match_id_mismatch", known, document("secret-other")),
                ("match: shard_mismatch", known,
                 document("secret-one", shardId="kakao")),
                ("match: asset_missing", known, match_document("secret-one")),
                ("match: asset_missing", known, document("secret-one", url="")),
                ("match: asset_ambiguous", known, two_urls),
                ("match: asset_url_invalid", known,
                 document("secret-one", url="http://telemetry.example/x")),
                ("match: asset_url_invalid", known,
                 document("secret-one", url="https://telemetry.example:abc/x")),
                ("match: asset_url_invalid", known,
                 document("secret-one", url="https://telemetry example/x")),
                ("telemetry: telemetry_empty", [], document("secret-one")),
                ("telemetry: invalid_schema", {"a": 1}, document("secret-one")),
                ("telemetry: telemetry_no_known_event", [event("LogNew", 0)],
                 document("secret-one"))):
            with self.subTest(code):
                put_pair(self.root, "secret-one", telemetry=telemetry, document=match)
                self.assert_stops(code)

    def test_every_bad_pair_is_counted(self):
        for name in ("secret-one", "secret-two"):
            self.path("telemetry", name).write_bytes(b"[]")
        self.assert_stops("telemetry: telemetry_checksum_mismatch", 2)


class ChecksTest(TemporaryRoot):
    def test_no_pairs(self):
        with self.assertRaises(RealDataError) as caught:
            real016.read_bronze(self.root)
        self.assertEqual(caught.exception.counts, {"manifest: no_pairs": 1})

    def test_asset_url_with_a_port_is_good(self):
        match = document("secret-one", url="https://telemetry.example:443/x")
        real016._check_asset(match["data"], match["included"])

    def test_asset_url_syntax_is_that_of_the_collector(self):
        """The expected values are those of url.Parse and isPlainHTTPS in Go."""
        for url, good in (
                (URL + "?sig=a%2Fb&x=%zz", True),
                ("https://telemetry_1.example/a b", True),
                ("https://[::1]:443/x", True),
                ("https://telemetry example/x", False),
                ("https://telemetry\\example/x", False),
                ("https://telemetry%20example/x", False),
                ("https://telemetry.\nexample/x", False),
                (" https://telemetry.example/x", False),
                ("https://telemetry.example/%zz", False),
                ("https://user@telemetry.example/x", False),
                ("https:///x", False)):
            with self.subTest(url):
                self.assertIs(real016._is_plain_https(url), good)

    def test_sample_period_is_chronological(self):
        """As text, the later time with a fraction would come first."""
        early, late = "2026-12-01T00:00:00Z", "2026-12-01T00:00:00.5Z"
        sample = real016._sample([
            {"created_at": value, "map": None, "mode": None, "roster_valid": True}
            for value in (late, None, early)])
        self.assertEqual((sample["first_created_at"], sample["last_created_at"]),
                         (early, late))

    def test_differences_are_counted_without_matches(self):
        key, other = ("steam", "secret-one"), ("steam", "secret-two")
        with self.assertRaises(RealDataError) as caught:
            real016._require_equal("serving", {
                "gold": {key: {"kills": 1}, other: {"kills": 0}},
                "serving": {key: {"kills": 2}}}, ["page.all"])
        self.assertEqual(caught.exception.counts,
                         {"serving.kills": 1, "serving.match": 1, "page.all": 1})
        self.assertNotIn("secret", str(caught.exception))

    def test_unexpected_errors_name_the_stage_only(self):
        with self.assertRaises(RealDataError) as caught, real016._stage("gold"):
            raise OSError("/data/secret-one.json")
        self.assertEqual(str(caught.exception), "gold failed: OSError=1")
        self.assertTrue(caught.exception.__suppress_context__)

    def test_database_with_another_snapshot_is_refused(self):
        with mock.patch.object(real016, "install"), \
                mock.patch.object(real016, "current",
                                  return_value={"snapshot_id": "old"}), \
                mock.patch.object(real016, "_publish") as publish, \
                self.assertRaises(RealDataError):
            real016.publish_twice(None, self.root, "new")
        publish.assert_not_called()

    def test_evidence_line(self):
        report = {"matches": dict.fromkeys(real016.STAGES, 3), "events": 15,
                  "rejected": 0, "gold_rows": 9, "kills": 0, "mismatches": 0}
        self.assertEqual(
            real016.evidence_line(report),
            "EVIDENCE REAL016 bronze=3 silver=3 gold=3 serving=3 dashboard=3 "
            "events=15 rejected=0 gold_rows=9 kills=0 mismatches=0")
        for change in ({"matches": {**report["matches"], "gold": 2}},
                       {"mismatches": 1}, {"events": 0}, {"kills": None}):
            with self.subTest(change), self.assertRaises(ValueError):
                real016.evidence_line({**report, **change})


class PipelineTest(unittest.TestCase):
    """The whole path with Spark and PostgreSQL, and once more from Bronze."""

    @classmethod
    def setUpClass(cls):
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        root = Path(temporary.name)
        build(root / "data")
        database = real016.temporary_database()
        conn = database.__enter__()
        cls.addClassCleanup(database.__exit__, None, None, None)
        # The JVM is shared with test_f014, and keeps its event log settings. Their
        # directory is gone by now.
        spark = SparkSession.builder.master("local[2]").appName("wwdm-real016") \
            .config("spark.ui.showConsoleProgress", "false") \
            .config("spark.eventLog.enabled", "false").getOrCreate()
        cls.addClassCleanup(spark.stop)
        spark.sparkContext.setLogLevel("ERROR")
        cls.event_log = spark.sparkContext.getConf().get("spark.eventLog.enabled")
        cls.report, cls.again = (
            real016.validate(spark, conn, root / "data", root / name)
            for name in ("first", "second"))

    def test_event_log_of_other_tests_is_not_inherited(self):  # QA-016-01
        self.assertEqual(self.event_log, "false")

    def test_counts_agree_with_the_fixture(self):
        report = self.report
        self.assertEqual(report["matches"], dict.fromkeys(real016.STAGES, 3))
        self.assertEqual(
            {name: report[name] for name in (
                "events", "accepted_events", "rejected", "hits", "kills", "mismatches")},
            {"events": 15, "accepted_events": 14, "rejected": 1, "hits": 2, "kills": 1,
             "mismatches": 0})
        self.assertEqual(Decimal(report["damage"]), Decimal("22.345678901"))

    def test_differences_are_explained(self):
        report = self.report
        self.assertEqual(report["rejected_by_reason"], {"event: missing_timestamp": 1})
        self.assertEqual(report["damage_rules"], {
            "accepted": 2, "environment": 1, "event_rejected": 1, "roster_invalid": 1,
            "zero_damage": 1})
        self.assertEqual(report["damage_events"],
                         {"eligible": 2, "excluded": 2, "missing": 1})
        self.assertEqual(report["kill_events"],
                         {"eligible": 1, "excluded": 1, "missing": 0})
        self.assertEqual(report["silver_rows"]["events"], 14)
        self.assertEqual(report["gold_rows"], sum(report["gold_tables"].values()))
        self.assertGreater(report["gold_tables"]["contributions"], 0)

    def test_second_run_changes_nothing(self):
        self.assertEqual(self.again, self.report)
        self.assertEqual(self.report["serving_rows"]["coverage"], 3)
        self.assertEqual(self.report["serving_rows"]["snapshots"], 1)

    def test_scope_without_identifiers(self):
        self.assertEqual(self.report["sample"], {
            "shard": "steam", "maps": {"MapOne": 1, "MapTwo": 2},
            "modes": {"solo-fpp": 1, "squad-fpp": 2},
            "first_created_at": "2026-12-01T00:00:00Z",
            "last_created_at": "2026-12-01T00:00:00Z", "roster_invalid_matches": 1})
        self.assertEqual(self.report["dashboard_filters"], 6)
        text = json.dumps(self.report)
        for secret in ("secret", "https", "account."):
            self.assertNotIn(secret, text)
        self.assertIn(" rejected=1 ", real016.evidence_line(self.report))


if __name__ == "__main__":
    unittest.main()
