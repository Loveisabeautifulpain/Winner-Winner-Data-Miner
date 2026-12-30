"""Manifest, checksum and lock checks. No service is needed."""

import contextlib
import copy
import io
import json
import re
import tempfile
import unittest
from pathlib import Path

from benchmarks import f014, reconcile
from infra.compose import release, runtime_lock
from infra.compose.release import ReleaseError, not_run

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs/release"


def locked_versions():
    """What runtime_versions returns if everything agrees with the lock."""
    lock, packages = runtime_lock.read_locks()
    return {
        **lock["exact"], "go": "1.22.12", "postgresql": "15.14", "packages": packages,
        "jars": {name: jar["sha256"] for name, jar in lock["jars"].items()}}


def ready_manifest():
    """The sample with a value or PASS everywhere, so that nothing blocks it."""
    sha = "a" * 64
    files = {"files": 1, "bytes": 2, "sha256": sha}
    passed = {"status": "PASS", "source": "unit test"}
    manifest = release.load_json(DOCS / "manifest.sample.json")
    manifest["sample"] = False
    manifest["release"]["commit_sha"] = "b" * 40
    manifest["data"] = {
        "snapshot_id": "s2", "reference_manifest_sha256": sha, "batch_id": "b2",
        "batch_manifest_sha256": sha, "bronze": files, "batch": files}
    manifest["schemas"]["postgresql_migration"]["sha256"] = sha
    manifest["runtime"] |= {
        "versions": locked_versions(), "python_lock_sha256": sha,
        "runtime_lock_sha256": sha, "transitive_packages": passed}
    manifest["compatibility"] = dict.fromkeys(manifest["compatibility"], passed)
    manifest["benchmark"]["results"] = passed
    manifest["expected_totals"]["sha256"] = sha
    manifest["rollback"] |= {"previous_snapshot_id": "s1", "previous_batch_id": "b1"}
    manifest["evidence"] = dict.fromkeys(manifest["evidence"], passed)
    return manifest


def run_main(*args):
    with contextlib.redirect_stdout(io.StringIO()) as out, \
            contextlib.redirect_stderr(io.StringIO()):
        return release.main([str(arg) for arg in args]), out.getvalue()


class TemporaryTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.data = self.root / "data"
        f014.put_late(self.data, 20)

    def write(self, manifest):
        path = self.root / "manifest.json"
        path.write_text(json.dumps(manifest), "utf-8")
        return path


class ChecksumTest(TemporaryTest):
    def test_ac1_preflight_accepts_the_same_files(self):
        found = release.describe(self.data)
        self.assertEqual(found["files"], 3)
        self.assertEqual(release.preflight(self.data, found), found)

    def test_ac3_preflight_refuses_any_other_content(self):
        want = release.describe(self.data)
        telemetry = self.data / "bronze/telemetry/steam/f010.json"
        original = telemetry.read_bytes()

        def damage():
            telemetry.write_bytes(original.replace(b"20", b"21"))

        def rename():
            telemetry.rename(telemetry.with_name("other.json"))

        def add():
            (self.data / "extra.json").write_text("{}")

        def link():
            (self.data / "link").symlink_to(telemetry)

        for change in (damage, rename, add, link):
            with self.subTest(change.__name__):
                change()
                with self.assertRaises(ReleaseError):
                    release.preflight(self.data, want)
                for name in ("other.json", "f010.json"):
                    telemetry.with_name(name).unlink(missing_ok=True)
                for name in ("extra.json", "link"):
                    (self.data / name).unlink(missing_ok=True)
                telemetry.write_bytes(original)
                release.preflight(self.data, want)
        with self.assertRaises(ReleaseError):
            release.describe(self.root / "absent")

    def test_ac1_data_stays_outside_git(self):
        want = release.describe(self.data)
        (self.root / ".git").mkdir()
        with self.assertRaisesRegex(ReleaseError, "Git"):
            release.preflight(self.data, want)

    def test_ac3_batch_manifest_agrees_with_the_record(self):
        """CR-015-01: the files are good, one field of the record is not."""
        batch = self.root / "batch"
        batch.mkdir()
        path = batch / "manifest.json"
        path.write_text(json.dumps({
            "snapshot_id": "s2", "batch_id": "b2",
            "reference_manifest_sha256": "a" * 64}), "utf-8")
        manifest = ready_manifest()
        manifest["data"] |= {
            "batch_manifest_sha256": release.file_sha256(path),
            "bronze": release.describe(self.data), "batch": release.describe(batch)}

        def preflight(changed):
            return run_main("preflight", self.write(changed),
                            "--data-root", self.data, "--batch", batch)[0]

        self.assertEqual(preflight(manifest), 0)
        for name in ("batch_manifest_sha256", "snapshot_id", "batch_id",
                     "reference_manifest_sha256"):
            with self.subTest(name):
                changed = copy.deepcopy(manifest)
                changed["data"][name] = "0" * 64
                self.assertEqual(preflight(changed), 2)
                with self.assertRaisesRegex(ReleaseError, f" {name}$"):
                    release.check_batch(batch, changed["data"])
        for text in ("[]", "{", "{}"):
            with self.subTest(text), self.assertRaises(ReleaseError):
                path.write_text(text)
                release.check_batch(batch, manifest["data"])


class ManifestTest(TemporaryTest):
    def test_ac1_complete_manifest_is_releasable(self):
        self.assertEqual(release.validate(ready_manifest()), [])

    def test_ac1_every_field_is_mandatory(self):
        for section, names in release.FIELDS.items():
            for name in names:
                with self.subTest(section=section, name=name):
                    manifest = ready_manifest()
                    del manifest[section][name]
                    with self.assertRaisesRegex(ReleaseError, name):
                        release.validate(manifest)

    def test_ac1_version_matrix_is_complete(self):
        """CR-015-02: no component is missing, NOT RUN is valid but blocks."""
        for path in release.VERSIONS:
            place = "runtime.versions." + ".".join(path)
            with self.subTest(place):
                manifest = ready_manifest()
                parent = manifest["runtime"]["versions"]
                for name in path[:-1]:
                    parent = parent[name]
                parent[path[-1]] = not_run("why")
                self.assertEqual(release.validate(manifest), [place + ": NOT RUN, why"])
                parent[path[-1]] = "missing"
                with self.assertRaisesRegex(ReleaseError, re.escape(place)):
                    release.validate(manifest)
                del parent[path[-1]]
                with self.assertRaisesRegex(ReleaseError, re.escape(place)):
                    release.validate(manifest)
        for versions in ({"spark": "3.5.8"}, {"status": "PASS", "source": "x"}):
            with self.subTest(versions=versions):
                manifest = ready_manifest()
                manifest["runtime"]["versions"] = versions
                with self.assertRaisesRegex(ReleaseError, "runtime.versions"):
                    release.validate(manifest)

    def test_ac1_invalid_values(self):
        def configuration(m):
            m["configuration"][0]["value"] = "x"

        def dsn(m):
            m["benchmark"]["command"] = "run postgresql://u:hidden@127.0.0.1/db"

        changes = {
            "schema": lambda m: m.update(schema_version=2),
            "commit": lambda m: m["release"].update(commit_sha="HEAD"),
            "checksum": lambda m: m["data"].update(batch_manifest_sha256="abc"),
            "null": lambda m: m["data"].update(snapshot_id=None),
            "no reason": lambda m: m["evidence"].update(qa=not_run("")),
            "no source": lambda m: m["evidence"].update(qa={"status": "PASS"}),
            "unknown status": lambda m: m["evidence"].update(
                qa={"status": "OK", "source": "x", "reason": "x"}),
            "no limits": lambda m: m.update(limits=[]),
            "configuration value": configuration, "password in a DSN": dsn}
        for name, change in changes.items():
            with self.subTest(name):
                manifest = ready_manifest()
                change(manifest)
                with self.assertRaises(ReleaseError) as caught:
                    release.validate(manifest)
                self.assertNotIn("hidden", str(caught.exception))

    def test_ac4_missing_evidence_blocks_the_release(self):
        for name in release.FIELDS["evidence"]:
            for status in (release.NOT_RUN, release.FAIL):
                with self.subTest(name=name, status=status):
                    manifest = copy.deepcopy(ready_manifest())
                    manifest["evidence"][name] = {"status": status, "reason": "why"}
                    self.assertEqual(release.validate(manifest),
                                     [f"evidence.{name}: {status}, why"])

    def test_ac1_sample_has_the_format_but_is_blocked(self):
        sample = release.load_json(DOCS / "manifest.sample.json")
        blockers = "\n".join(release.validate(sample))
        for place in ("sample:", "release.commit_sha:", "data.snapshot_id:",
                      "evidence.qa:"):
            self.assertIn(place, blockers)
        lock, _ = runtime_lock.read_locks()
        self.assertEqual(sample["runtime"]["images"], lock["images"])
        self.assertEqual(sample["configuration"], list(release.CONFIGURATION))

    def test_command_line(self):
        manifest = ready_manifest()
        manifest["data"]["bronze"] = release.describe(self.data)
        path = self.write(manifest)
        self.assertEqual(run_main("check", path)[0], 0)
        self.assertEqual(run_main("preflight", path, "--data-root", self.data)[0], 0)
        (self.data / "extra").write_text("x")
        self.assertEqual(run_main("preflight", path, "--data-root", self.data)[0], 2)
        code, text = run_main("check", DOCS / "manifest.sample.json")
        self.assertEqual(code, 1)
        self.assertIn("release blocked", text)
        path.write_text("{")
        self.assertEqual(run_main("check", path)[0], 2)


class LockTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lock, cls.packages = runtime_lock.read_locks()

    def actual(self):
        return locked_versions()

    def test_ac1_versions(self):
        self.assertEqual(runtime_lock.version_differences(
            self.lock, self.packages, self.actual()), [])
        for name, value in (("spark", "3.5.7"), ("scala", "2.13.8"),
                            ("kafka_clients", "3.4.1"), ("go", "1.220.1"),
                            ("postgresql", "16.1")):
            with self.subTest(name):
                found = runtime_lock.version_differences(
                    self.lock, self.packages, {**self.actual(), name: value})
                self.assertEqual(len(found), 1)
                self.assertIn(value, found[0])
        actual = self.actual()
        actual["packages"]["psycopg"] = "missing"
        actual["jars"].pop("pool.jar")
        self.assertEqual(len(runtime_lock.version_differences(
            self.lock, self.packages, actual)), 2)

    def test_ac1_python_lock_has_exact_versions(self):
        self.assertEqual(runtime_lock.parse_python_lock("# x\na[b]==1.0\n"),
                         {"a": "1.0"})
        for text in ("a>=1.0", "a", "a==1.0\na==1.1", "", "a==1.*"):
            with self.subTest(text), self.assertRaises(ReleaseError):
                runtime_lock.parse_python_lock(text)

    def test_ac1_build_files_and_lock(self):
        text = "\n".join([
            *self.lock["images"].values(),
            *(f"ADD --checksum=sha256:{jar['sha256']} x"
              for jar in self.lock["jars"].values()),
            *(f"pip install '{name}=={version}'"
              for name, version in self.packages.items())])

        def differences(changed):
            return runtime_lock.source_differences(self.lock, self.packages, [changed])

        self.assertEqual(differences(text), [])
        self.assertEqual(len(differences(text.replace("pyspark==3.5.8",
                                                      "pyspark==3.5.7"))), 2)
        self.assertEqual(len(differences(text + "\nnew==1.0")), 1)
        self.assertEqual(len(differences(text.replace("apache/kafka:3.9.1",
                                                      "apache/kafka:3.9.0"))), 1)

    def test_ac1_compose_broker_has_the_locked_image(self):
        text = (ROOT / "infra/compose/kafka.yaml").read_text("utf-8")
        self.assertIn("image apache/kafka", text)
        self.assertIn(self.lock["images"]["kafka"], text)


class ExpectedTest(unittest.TestCase):
    def test_ac2_totals_come_from_the_oracle(self):
        steps = release.load_json(DOCS / "expected.json")["steps"]
        first = f014.expected()
        for name, facts in (("history", first), (
                "cover", {**first, f014.LATE: f014.late_facts(20)})):
            total = reconcile.totals(facts)
            with self.subTest(name):
                self.assertEqual(steps[name]["historical"], {
                    "matches": len(facts), "hits": total["hits"],
                    "kills": total["kills"], "damage": str(total["damage"])})


if __name__ == "__main__":
    unittest.main()
