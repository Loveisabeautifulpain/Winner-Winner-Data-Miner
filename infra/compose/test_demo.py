"""The demo of the runbook, run once with real services. The tests read its results."""

import tempfile
import unittest
from pathlib import Path

from infra.compose import publishing, release, runtime_lock
from infra.compose.demo import STEPS, Demo, evidence, services, smoke
from services.serving import canonical_state


class DemoTest(unittest.TestCase):
    maxDiff = None

    @classmethod
    def setUpClass(cls):
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        with services() as (spark, conn, dsn):
            cls.lock, cls.versions, cls.wrong = smoke(spark, conn)
            cls.demo = Demo(Path(temporary.name), spark, conn, dsn).run()
            cls.manifest = cls.demo.release_manifest(cls.versions, cls.lock)
            cls.refusals = cls.refuse(conn)

    @classmethod
    def refuse(cls, conn):
        """S1 is active. Each call must raise and change nothing."""
        want, found = cls.demo.expected["cover"], {}
        first, second = (cls.demo.batches[name].path for name in ("S1", "S2"))
        before = canonical_state(conn)
        for name, historical, previous in (
                ("no previous batch", want["historical"], None),
                ("other previous batch", want["historical"], second),
                ("wrong totals", {**want["historical"], "hits": 71}, first)):
            try:
                publishing.publish_checked(
                    conn, second, historical=historical, unified=want["unified"],
                    previous=previous)
                error = None
            except release.ReleaseError as caught:
                error = type(caught).__name__
            found[name] = (error, canonical_state(conn) == before)
        return found

    def assert_steps(self, *names):
        for name in names:
            expected, actual = self.demo.expected[name], self.demo.actual[name]
            evidence("step " + name, expected=expected, actual=actual)
            with self.subTest(name):
                self.assertEqual(actual, expected)

    def test_ac1_smoke_versions_match_the_lock(self):
        evidence("AC1 smoke", versions=self.versions, differences=self.wrong,
                 installed=runtime_lock.installed_packages())
        self.assertEqual(self.wrong, [])

    def test_ac1_release_manifest(self):
        blockers = release.validate(self.manifest)
        evidence("AC1 release", manifest=self.manifest, blockers=blockers)
        self.assertEqual({blocker.partition(":")[0] for blocker in blockers}, {
            "release.commit_sha", "runtime.transitive_packages",
            "compatibility.compose_services", "benchmark.results",
            *("evidence." + name for name in release.FIELDS["evidence"])})

    def test_ac2_history_a_b_and_steam_fallback(self):
        self.assertEqual(tuple(self.demo.actual), STEPS)
        self.assert_steps("history", "path_a", "cover", "path_b", "steam_fallback")

    def test_ac3_restart_rebuild_and_wrong_checksum(self):
        evidence("AC3 restart", backlog_after_stop=self.demo.backlog_after_stop)
        self.assert_steps("bad_checksum", "path_b", "rebuild")

    def test_ac4_rollback(self):
        self.assert_steps("failed_check", "rollback")
        evidence("AC4 refusals", actual=self.refusals)
        self.assertEqual(self.refusals, {
            "no previous batch": ("ReleaseError", True),
            "other previous batch": ("ReleaseError", True),
            "wrong totals": ("CheckFailed", True)})


if __name__ == "__main__":
    unittest.main()
