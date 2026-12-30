"""Independent acceptance QA suite for WWDM TASK-015 (offline synthetic fixtures only).

Expected outcomes are derived independently from tasks/TASK-015.md,
docs/roadmaps/data-engineering.md, docs/architecture/decisions.md (ADR 010),
docs/testing/fixtures.md (F007-F015, S01-S15), docs/testing/test-strategy.md,
and review findings CR-015-01, CR-015-02, and QA-015-01.

Uses one Spark local[2] session (console progress disabled), real Kafka KRaft on
WWDM_KAFKA, Go publisher via subprocess, disposable PostgreSQL databases on
WWDM_PG_DSN, release CLI via subprocess, and temporary directories outside Git.
Real snapshots, live collector calls, and Docker Compose service launches are NOT RUN.
"""

import copy
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
import uuid
from decimal import Decimal
from pathlib import Path

from psycopg import conninfo, sql
from pyspark.sql import SparkSession

from apps.dashboard import Filters, history, overview, read_snapshot
from apps.dashboard.tournament import load_tournaments
from benchmarks import f014
from infra.compose import publishing, release, runtime_lock
from infra.compose.demo import STEPS, Demo, flip_byte, smoke
from services.serving import (
    InvalidInput,
    canonical_state,
    connect,
    current,
    fetch,
    install,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCS_RELEASE = REPO_ROOT / "docs" / "release"

# Independently hand-derived numeric oracles from docs/testing/fixtures.md (F007-F015).
QA_EXPECTED_S1_TOTALS = {"matches": 29, "hits": 69, "kills": 3, "damage": "735"}
QA_EXPECTED_S2_TOTALS = {"matches": 30, "hits": 70, "kills": 3, "damage": "755"}
QA_EXPECTED_STEAM_MATCHES_S2 = 28
QA_EXPECTED_KAKAO_MATCHES_S2 = 2
QA_EXPECTED_PATH_B_SESSIONS = {
    "f007": {"events": 1, "hits": 1, "kills": 0, "damage": "10"},
    "f009": {"events": 5, "hits": 2, "kills": 1, "damage": "20"},
}

QA_EXPECTED_STEPS = {
    "history": {
        "active": "S1",
        "historical": QA_EXPECTED_S1_TOTALS,
        "unified": QA_EXPECTED_S1_TOTALS,
        "recent_matches": 0,
        "pending_matches": 0,
    },
    "path_a": {
        "active": "S1",
        "historical": QA_EXPECTED_S1_TOTALS,
        "unified": QA_EXPECTED_S2_TOTALS,
        "recent_matches": 1,
        "pending_matches": 0,
    },
    "bad_checksum": {
        "active": "S1",
        "historical": QA_EXPECTED_S1_TOTALS,
        "unified": QA_EXPECTED_S2_TOTALS,
        "recent_matches": 1,
        "pending_matches": 0,
        "bad_bronze": "refused",
        "bad_batch": "refused",
        "bad_manifest_checksum": "refused",
        "canonical_unchanged": True,
    },
    "failed_check": {
        "active": "S1",
        "historical": QA_EXPECTED_S1_TOTALS,
        "unified": QA_EXPECTED_S2_TOTALS,
        "recent_matches": 1,
        "pending_matches": 0,
        "publication": "refused",
    },
    "cover": {
        "active": "S2",
        "historical": QA_EXPECTED_S2_TOTALS,
        "unified": QA_EXPECTED_S2_TOTALS,
        "recent_matches": 0,
        "pending_matches": 0,
    },
    "path_b": {
        "active": "S2",
        "historical": QA_EXPECTED_S2_TOTALS,
        "unified": QA_EXPECTED_S2_TOTALS,
        "recent_matches": 0,
        "pending_matches": 0,
        "stopped_with_backlog": True,
        "backlog_after_restart": 0,
        "sessions": QA_EXPECTED_PATH_B_SESSIONS,
        "canonical_unchanged": True,
    },
    "steam_fallback": {
        "active": "S2",
        "historical": QA_EXPECTED_S2_TOTALS,
        "unified": QA_EXPECTED_S2_TOTALS,
        "recent_matches": 0,
        "pending_matches": 0,
        "tournament_replay": "refused",
        "tournament_reason": "no_verified_link",
        "tournament_matches": 0,
        "steam_matches": QA_EXPECTED_STEAM_MATCHES_S2,
        "session_sources": ["steam"],
        "sessions_with_tournament": 0,
        "page_matches": [30, 30],
        "pages": {"exceptions": 0, "errors": 0},
    },
    "rebuild": {
        "active": "S2",
        "historical": QA_EXPECTED_S2_TOTALS,
        "unified": QA_EXPECTED_S2_TOTALS,
        "recent_matches": 0,
        "pending_matches": 0,
        "ledger_equal": True,
        "batch_equal": True,
        "publication_reused": True,
    },
    "rollback": {
        "active": "S1",
        "historical": QA_EXPECTED_S1_TOTALS,
        "unified": QA_EXPECTED_S2_TOTALS,
        "recent_matches": 1,
        "pending_matches": 0,
    },
}

# Required compatibility matrix components per ADR 010 and CR-015-02.
QA_REQUIRED_MATRIX_PATHS = (
    ("python",),
    ("java",),
    ("scala",),
    ("spark",),
    ("kafka_broker",),
    ("kafka_clients",),
    ("postgresql",),
    ("packages", "psycopg"),
    ("jars", "sql-kafka.jar"),
    ("jars", "token-provider.jar"),
    ("jars", "pool.jar"),
)

QA_EXPECTED_DEMO_BLOCKERS = {
    "release.commit_sha",
    "runtime.transitive_packages",
    "compatibility.compose_services",
    "benchmark.results",
    "evidence.AC1",
    "evidence.AC2",
    "evidence.AC3",
    "evidence.AC4",
    "evidence.regression",
    "evidence.qa",
}


def _evidence(topic, **values):
    print(
        "\nEVIDENCE "
        + json.dumps(
            {"qa": "TASK-015", "topic": topic, **values},
            default=str,
            separators=(",", ":"),
        ),
        flush=True,
    )


def _cli_release(*args):
    proc = subprocess.run(
        [sys.executable, "-B", "-m", "infra.compose.release", *[str(a) for a in args]],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )
    return proc.returncode, proc.stdout, proc.stderr


def _build_qa_ready_manifest():
    """Independently build a complete, non-blocked release manifest from lock contracts."""
    lock, packages = runtime_lock.read_locks(REPO_ROOT / "locks")
    sha = "a" * 64
    digest_block = {"files": 1, "bytes": 10, "sha256": sha}
    passed = {"status": "PASS", "source": "qa-independent-test"}
    return {
        "schema_version": 1,
        "sample": False,
        "release": {"commit_sha": "c" * 40, "planned_tag": "v0.1.0"},
        "data": {
            "snapshot_id": "snap-qa-s2",
            "reference_manifest_sha256": sha,
            "batch_id": "batch-qa-s2",
            "batch_manifest_sha256": sha,
            "bronze": digest_block,
            "batch": digest_block,
        },
        "schemas": {
            "bronze": 1,
            "silver": {"schema": 1, "transform": "normalize_v1"},
            "gold": "spark_batch_v1",
            "stream": {"schema": 1, "metric": "stream_v1"},
            "serving": 1,
            "postgresql_migration": {"path": "db/serving.sql", "sha256": sha},
        },
        "configuration": list(release.CONFIGURATION),
        "runtime": {
            "images": dict(lock["images"]),
            "versions": {
                **lock["exact"],
                "go": "1.22.12",
                "postgresql": "15.14",
                "packages": dict(packages),
                "jars": {name: info["sha256"] for name, info in lock["jars"].items()},
            },
            "python_lock_sha256": sha,
            "runtime_lock_sha256": sha,
            "transitive_packages": passed,
        },
        "compatibility": {
            "spark_kafka": passed,
            "spark_restart": passed,
            "postgresql": passed,
            "compose_services": passed,
        },
        "benchmark": {
            "command": "python -m unittest discover -s benchmarks -p test_*.py -v",
            "report": "reports/benchmark.md",
            "results": passed,
        },
        "expected_totals": {"path": "docs/release/expected.json", "sha256": sha},
        "limits": ["synthetic fixture F015 only, no real snapshot"],
        "rollback": {
            "previous_snapshot_id": "snap-qa-s1",
            "previous_batch_id": "batch-qa-s1",
            "procedure": "docs/release/runbook.md",
        },
        "evidence": {
            "AC1": passed,
            "AC2": passed,
            "AC3": passed,
            "AC4": passed,
            "regression": passed,
            "qa": passed,
        },
    }


def _set_nested(doc, path, value):
    cur = doc
    for key in path[:-1]:
        cur = cur[key]
    cur[path[-1]] = value


def _del_nested(doc, path):
    cur = doc
    for key in path[:-1]:
        cur = cur[key]
    del cur[path[-1]]


class Task015TargetedContractTest(unittest.TestCase):
    """Independent CLI, contract, negative, boundary, and counterexample checks (no services)."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def _write_json(self, name, obj):
        path = self.root / name
        path.write_text(json.dumps(obj, indent=2), encoding="utf-8")
        return path

    def test_ac1_cr015_02_version_matrix_and_cli_check_gates(self):
        """CR-015-02: reject incomplete compatibility matrix; NOT RUN keeps release blocked."""
        ready = _build_qa_ready_manifest()
        ready_path = self._write_json("ready.json", ready)

        # Complete manifest passes CLI check with exit 0.
        code, stdout, stderr = _cli_release("check", ready_path)
        self.assertEqual(code, 0, stderr)
        self.assertIn("all mandatory evidence is present", stdout)

        # Sample manifest has valid schema but is intentionally blocked (exit 1).
        code, stdout, stderr = _cli_release("check", DOCS_RELEASE / "manifest.sample.json")
        self.assertEqual(code, 1, stderr)
        self.assertIn("release blocked", stdout)
        for expected_blocker in (
            "sample:",
            "release.commit_sha:",
            "runtime.versions:",
            "evidence.qa:",
        ):
            self.assertIn(expected_blocker, stdout)

        # Exact CR-015-02 reproducer: only Spark 3.5.8 present must fail with exit 2.
        spark_only = copy.deepcopy(ready)
        spark_only["runtime"]["versions"] = {"spark": "3.5.8"}
        spark_only_path = self._write_json("spark_only.json", spark_only)
        code, _, stderr = _cli_release("check", spark_only_path)
        self.assertEqual(code, 2)
        self.assertIn("runtime.versions", stderr)

        # Counterexample: attempting to bypass matrix with PASS dict must fail.
        bypass = copy.deepcopy(ready)
        bypass["runtime"]["versions"] = {"status": "PASS", "source": "fabricated"}
        with self.assertRaises(release.ReleaseError):
            release.validate(bypass)

        # Every required ADR 010 matrix component: missing -> reject; NOT RUN -> blocked;
        # NOT RUN without reason -> reject; malformed value -> reject.
        for path in QA_REQUIRED_MATRIX_PATHS:
            place = "runtime.versions." + ".".join(path)
            with self.subTest(component=place):
                missing_doc = copy.deepcopy(ready)
                _del_nested(missing_doc["runtime"]["versions"], path)
                with self.assertRaises(release.ReleaseError):
                    release.validate(missing_doc)

                not_run_doc = copy.deepcopy(ready)
                _set_nested(
                    not_run_doc["runtime"]["versions"],
                    path,
                    {"status": "NOT RUN", "reason": "offline check gap"},
                )
                blockers = release.validate(not_run_doc)
                self.assertEqual(blockers, [f"{place}: NOT RUN, offline check gap"])

                no_reason_doc = copy.deepcopy(ready)
                _set_nested(
                    no_reason_doc["runtime"]["versions"],
                    path,
                    {"status": "NOT RUN", "reason": ""},
                )
                with self.assertRaises(release.ReleaseError):
                    release.validate(no_reason_doc)

                bad_value_doc = copy.deepcopy(ready)
                _set_nested(bad_value_doc["runtime"]["versions"], path, "not-valid-!!!")
                with self.assertRaises(release.ReleaseError):
                    release.validate(bad_value_doc)

        # CLI check confirms NOT RUN on a single matrix component exits 1 (blocked).
        single_nr = copy.deepcopy(ready)
        single_nr["runtime"]["versions"]["kafka_broker"] = {
            "status": "NOT RUN",
            "reason": "broker unavailable",
        }
        code, stdout, _ = _cli_release("check", self._write_json("single_nr.json", single_nr))
        self.assertEqual(code, 1)
        self.assertIn("runtime.versions.kafka_broker: NOT RUN", stdout)

        _evidence(
            "AC1_matrix_cli",
            required_components=len(QA_REQUIRED_MATRIX_PATHS),
            spark_only_rejected=True,
            not_run_blocks_release=True,
        )

    def test_ac1_ac3_cr015_01_preflight_manifest_checksum_and_git_boundary(self):
        """CR-015-01: preflight verifies Bronze, batch files, manifest SHA-256, and IDs."""
        bronze = self.root / "bronze_data"
        f014.put_late(bronze, 20)

        batch = self.root / "batch_s2"
        batch.mkdir()
        (batch / "part-000.parquet").write_bytes(b"synthetic-parquet-payload")
        batch_manifest_path = batch / "manifest.json"
        batch_meta = {
            "snapshot_id": "snap-qa-s2",
            "batch_id": "batch-qa-s2",
            "reference_manifest_sha256": "b" * 64,
        }
        batch_manifest_path.write_text(json.dumps(batch_meta), encoding="utf-8")

        manifest = _build_qa_ready_manifest()
        manifest["data"] = {
            **batch_meta,
            "batch_manifest_sha256": release.file_sha256(batch_manifest_path),
            "bronze": release.describe(bronze),
            "batch": release.describe(batch),
        }
        valid_path = self._write_json("preflight_valid.json", manifest)

        # Valid Bronze + batch + manifest metadata -> exit 0.
        code, stdout, stderr = _cli_release(
            "preflight", valid_path, "--data-root", bronze, "--batch", batch
        )
        self.assertEqual(code, 0, stderr)
        self.assertIn("checksum ok: bronze", stdout)
        self.assertIn("checksum ok: batch", stdout)

        # Exact CR-015-01 reproducer: Bronze & batch untouched, ONLY batch_manifest_sha256 = "0"*64.
        bad_sha_doc = copy.deepcopy(manifest)
        bad_sha_doc["data"]["batch_manifest_sha256"] = "0" * 64
        code, _, stderr = _cli_release(
            "preflight",
            self._write_json("bad_manifest_sha.json", bad_sha_doc),
            "--data-root",
            bronze,
            "--batch",
            batch,
        )
        self.assertEqual(code, 2)
        self.assertIn("batch_manifest_sha256", stderr)

        # Independent counterexamples: batch_manifest_sha256 matches, but snapshot_id,
        # batch_id, or reference_manifest_sha256 disagrees with batch/manifest.json.
        for field, wrong_val in (
            ("snapshot_id", "snap-other"),
            ("batch_id", "batch-other"),
            ("reference_manifest_sha256", "f" * 64),
        ):
            with self.subTest(mismatched_field=field):
                mutated = copy.deepcopy(manifest)
                mutated["data"][field] = wrong_val
                code, _, stderr = _cli_release(
                    "preflight",
                    self._write_json(f"bad_{field}.json", mutated),
                    "--data-root",
                    bronze,
                    "--batch",
                    batch,
                )
                self.assertEqual(code, 2)
                self.assertIn(field, stderr)

        # Damaged Bronze file -> exit 2.
        bad_bronze = self.root / "bad_bronze"
        shutil.copytree(bronze, bad_bronze)
        flip_byte(bad_bronze / "bronze" / "telemetry" / "steam" / "f010.json")
        code, _, _ = _cli_release(
            "preflight", valid_path, "--data-root", bad_bronze, "--batch", batch
        )
        self.assertEqual(code, 2)

        # Damaged batch file -> exit 2.
        bad_batch = self.root / "bad_batch"
        shutil.copytree(batch, bad_batch)
        flip_byte(bad_batch / "part-000.parquet")
        code, _, _ = _cli_release(
            "preflight", valid_path, "--data-root", bronze, "--batch", bad_batch
        )
        self.assertEqual(code, 2)

        # Symlink inside data root -> exit 2.
        link_bronze = self.root / "link_bronze"
        shutil.copytree(bronze, link_bronze)
        (link_bronze / "evil_link").symlink_to(valid_path)
        code, _, stderr = _cli_release("preflight", valid_path, "--data-root", link_bronze)
        self.assertEqual(code, 2)
        self.assertIn("symlink", stderr)

        # Sample manifest with NOT RUN data fields must never pass preflight.
        code, _, _ = _cli_release(
            "preflight",
            DOCS_RELEASE / "manifest.sample.json",
            "--data-root",
            bronze,
            "--batch",
            batch,
        )
        self.assertEqual(code, 2)

        # Data root inside a Git work tree must be rejected by preflight.
        git_parent = self.root / "repo_sim"
        git_parent.mkdir()
        (git_parent / ".git").mkdir()
        in_git_data = git_parent / "bronze_inside"
        shutil.copytree(bronze, in_git_data)
        code, _, stderr = _cli_release("preflight", valid_path, "--data-root", in_git_data)
        self.assertEqual(code, 2)
        self.assertIn("Git", stderr)

        _evidence(
            "AC1_AC3_preflight_cli",
            valid_exit=0,
            cr015_01_manifest_sha_exit=2,
            git_boundary_exit=2,
        )

    def test_ac1_secret_redaction_and_lock_compose_contracts(self):
        """Secrets are rejected without leaking values; lock and Compose contracts hold."""
        secret_tokens = ("SUPERSECRET99", "TOPSECRET42", "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig")
        cases = (
            (
                "dsn_password",
                lambda m: m["benchmark"].update(
                    command="run postgresql://wwdm:SUPERSECRET99@127.0.0.1:5432/wwdm"
                ),
            ),
            (
                "password_kv",
                lambda m: m["limits"].append("password=TOPSECRET42"),
            ),
            (
                "jwt_token",
                lambda m: m["limits"].append("eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig"),
            ),
            (
                "config_with_value",
                lambda m: m["configuration"][0].update(value="SUPERSECRET99"),
            ),
        )
        for label, mutate in cases:
            with self.subTest(secret_case=label):
                doc = _build_qa_ready_manifest()
                mutate(doc)
                with self.assertRaises(release.ReleaseError) as ctx:
                    release.validate(doc)
                msg = str(ctx.exception)
                for token in secret_tokens:
                    self.assertNotIn(token, msg)

        # Verify lock files structure and exact pins.
        lock, packages = runtime_lock.read_locks(REPO_ROOT / "locks")
        for key in ("python", "java", "scala", "spark", "kafka_broker", "kafka_clients"):
            self.assertIn(key, lock["exact"])
        self.assertEqual(set(lock["series"]), {"go", "postgresql"})
        self.assertIn("psycopg", packages)
        self.assertIn("pyspark", packages)
        self.assertIn("kafka-python", packages)
        self.assertIn("streamlit", packages)
        self.assertIn("plotly", packages)

        # Synthetic source_differences contract (independent of whether docker/ is mounted).
        matching_build = "\n".join(
            [
                *lock["images"].values(),
                *(f"ADD --checksum=sha256:{info['sha256']} /tmp/{name}" for name, info in lock["jars"].items()),
                *(f"{name}=={ver}" for name, ver in packages.items()),
            ]
        )
        self.assertEqual(runtime_lock.source_differences(lock, packages, [matching_build]), [])
        drifted_pkg = matching_build.replace(f"pyspark=={packages['pyspark']}", "pyspark==3.5.0")
        self.assertTrue(runtime_lock.source_differences(lock, packages, [drifted_pkg]))
        extra_pkg = matching_build + "\nextra-unpinned==1.2.3"
        self.assertTrue(runtime_lock.source_differences(lock, packages, [extra_pkg]))

        # Compose files: loopback-only ports, pinned Kafka image, no hardcoded PG password.
        kafka_yaml = (REPO_ROOT / "infra" / "compose" / "kafka.yaml").read_text("utf-8")
        self.assertIn(lock["images"]["kafka"], kafka_yaml)
        self.assertIn("127.0.0.1:9092:9092", kafka_yaml)
        self.assertIn('KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"', kafka_yaml)
        self.assertIn("--partitions 3", kafka_yaml)

        pg_yaml = (REPO_ROOT / "infra" / "compose" / "postgres.yaml").read_text("utf-8")
        self.assertIn("127.0.0.1:5432:5432", pg_yaml)
        self.assertIn("WWDM_PG_PASSWORD", pg_yaml)
        self.assertNotIn("password123", pg_yaml.lower())

    def test_ac2_ac4_docs_expected_runbook_and_pilot_unchanged(self):
        """expected.json matches independent oracles; runbook covers limits/NOT RUN/rollback."""
        expected_doc = release.load_json(DOCS_RELEASE / "expected.json")
        self.assertEqual(expected_doc["steps"], QA_EXPECTED_STEPS)

        runbook = (DOCS_RELEASE / "runbook.md").read_text("utf-8")
        for required_phrase in (
            "preflight",
            "--batch",
            "publish_checked",
            "runtime.versions",
            "rollback",
            "NOT RUN",
            "Giới hạn",
            "F015",
            "29, 69, 3, 735",
            "30, 70, 3, 755",
            "28 trận Steam",
            "Snapshot thật",
            "Liên kết giải thật",
        ):
            with self.subTest(runbook_phrase=required_phrase):
                self.assertIn(required_phrase, runbook)

        # Pilot report conclusion remains unaltered.
        pilot = (REPO_ROOT / "reports" / "pilot.md").read_text("utf-8")
        self.assertIn("Đề xuất: GO", pilot)
        self.assertIn("100/100", pilot)


class Task015IntegrationAcceptanceTest(unittest.TestCase):
    """End-to-end offline acceptance QA for TASK-015 using one Spark local[2] session."""

    maxDiff = None

    @classmethod
    def setUpClass(cls):
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.work = Path(temporary.name).resolve()
        cls.run_uid = uuid.uuid4().hex[:8]

        admin = connect()
        cls.addClassCleanup(admin.close)
        cls.db_main = "wwdm_qa15_" + cls.run_uid
        cls.db_rebuild = "wwdm_qa15_rec_" + cls.run_uid
        for dbname in (cls.db_main, cls.db_rebuild):
            admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(dbname)))
            cls.addClassCleanup(
                admin.execute,
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(dbname)),
            )

        cls.dsn_main = conninfo.make_conninfo(os.environ["WWDM_PG_DSN"], dbname=cls.db_main)
        cls.dsn_rebuild = conninfo.make_conninfo(os.environ["WWDM_PG_DSN"], dbname=cls.db_rebuild)
        cls.conn = connect(cls.dsn_main)
        cls.addClassCleanup(cls.conn.close)
        install(cls.conn)

        cls.conn_rebuild = connect(cls.dsn_rebuild)
        cls.addClassCleanup(cls.conn_rebuild.close)
        install(cls.conn_rebuild)

        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("wwdm-qa-task015")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        # 1. AC1 smoke check against locks/.
        cls.lock, cls.versions, cls.version_diffs = smoke(cls.spark, cls.conn)

        # 2. Full offline runbook demo (single materialization across all 9 steps).
        cls.demo = Demo(cls.work, cls.spark, cls.conn, cls.dsn_main).run()
        cls.manifest = cls.demo.release_manifest(cls.versions, cls.lock)
        cls.manifest_path = cls.work / "release-manifest.json"
        cls.manifest_path.write_text(
            json.dumps(cls.manifest, indent=2, sort_keys=True, default=str) + "\n",
            encoding="utf-8",
        )

        # Stop Spark immediately after Spark steps finish to free JVM memory.
        cls.spark.stop()

        # 3. Independent CR-015-01 & AC3/AC4 live PostgreSQL checks on main DB (S1 is active).
        cls.live_refusals = cls._run_live_db_refusals()

        # 4. Independent AC2/AC3/AC4 checks on a second clean PostgreSQL DB (rebuild from S2).
        cls.clean_rebuild = cls._run_clean_db_rebuild_and_rollback()

    @classmethod
    def _run_live_db_refusals(cls):
        """With S1 active on main DB, verify pre-publish refusals and post-switch auto-rollback."""
        s1_path = Path(cls.demo.batches["S1"].path)
        s2_path = Path(cls.demo.batches["S2"].path)
        s1_id = cls.demo.records["S1"]["snapshot_id"]
        s2_data = cls.demo.records["S2"]

        before_state = canonical_state(cls.conn)
        before_gen = current(cls.conn)["generation"]
        before_active = current(cls.conn)["snapshot_id"]

        bad_parquet_dir = cls.work / "qa-bad-parquet-s2"
        shutil.copytree(s2_path, bad_parquet_dir)
        flip_byte(next(iter(sorted((bad_parquet_dir / "gold" / "contributions").rglob("*.parquet")))))

        cases = (
            (
                "cr015_01_bad_manifest_sha256",
                s2_path,
                QA_EXPECTED_S2_TOTALS,
                QA_EXPECTED_S2_TOTALS,
                s1_path,
                {**s2_data, "batch_manifest_sha256": "0" * 64},
                release.ReleaseError,
            ),
            (
                "cr015_01_bad_snapshot_id",
                s2_path,
                QA_EXPECTED_S2_TOTALS,
                QA_EXPECTED_S2_TOTALS,
                s1_path,
                {**s2_data, "snapshot_id": "wrong-snapshot"},
                release.ReleaseError,
            ),
            (
                "cr015_01_bad_batch_id",
                s2_path,
                QA_EXPECTED_S2_TOTALS,
                QA_EXPECTED_S2_TOTALS,
                s1_path,
                {**s2_data, "batch_id": "wrong-batch"},
                release.ReleaseError,
            ),
            (
                "cr015_01_bad_reference_sha256",
                s2_path,
                QA_EXPECTED_S2_TOTALS,
                QA_EXPECTED_S2_TOTALS,
                s1_path,
                {**s2_data, "reference_manifest_sha256": "f" * 64},
                release.ReleaseError,
            ),
            (
                "bad_parquet_checksum",
                bad_parquet_dir,
                QA_EXPECTED_S2_TOTALS,
                QA_EXPECTED_S2_TOTALS,
                s1_path,
                s2_data,
                InvalidInput,
            ),
            (
                "wrong_historical_totals",
                s2_path,
                {**QA_EXPECTED_S2_TOTALS, "damage": "756"},
                QA_EXPECTED_S2_TOTALS,
                s1_path,
                s2_data,
                publishing.CheckFailed,
            ),
            (
                "missing_previous_batch",
                s2_path,
                QA_EXPECTED_S2_TOTALS,
                QA_EXPECTED_S2_TOTALS,
                None,
                s2_data,
                release.ReleaseError,
            ),
            (
                "wrong_previous_batch",
                s2_path,
                QA_EXPECTED_S2_TOTALS,
                QA_EXPECTED_S2_TOTALS,
                s2_path,
                s2_data,
                release.ReleaseError,
            ),
        )

        results = {"initial_active_is_s1": before_active == s1_id}
        for name, batch_dir, hist, unif, prev, data, expected_exc in cases:
            caught_type = None
            try:
                publishing.publish_checked(
                    cls.conn,
                    batch_dir,
                    historical=hist,
                    unified=unif,
                    previous=prev,
                    data=data,
                )
            except expected_exc as exc:
                caught_type = type(exc).__name__
            results[name] = {
                "error": caught_type,
                "canonical_unchanged": canonical_state(cls.conn) == before_state,
                "generation_unchanged": current(cls.conn)["generation"] == before_gen,
                "active_is_s1": current(cls.conn)["snapshot_id"] == s1_id,
            }

        # Auto-rollback when unified totals fail AFTER switching pointer S1 -> S2 -> S1.
        auto_rb_error = None
        try:
            publishing.publish_checked(
                cls.conn,
                s2_path,
                historical=QA_EXPECTED_S2_TOTALS,
                unified={**QA_EXPECTED_S2_TOTALS, "hits": 999},
                previous=s1_path,
                data=s2_data,
            )
        except publishing.CheckFailed as exc:
            auto_rb_error = type(exc).__name__
        after_auto_rb = current(cls.conn)
        results["auto_rollback_on_unified_mismatch"] = {
            "error": auto_rb_error,
            "active_is_s1": after_auto_rb["snapshot_id"] == s1_id,
            "before_generation": before_gen,
            "after_generation": after_auto_rb["generation"],
            "generation_delta": after_auto_rb["generation"] - before_gen,
            "historical": publishing.historical_totals(cls.conn),
            "unified": publishing.unified_totals(cls.conn),
            "recent_matches": len(
                {(r["shard"], r["match_id"]) for r in fetch(cls.conn, "recent")}
            ),
            "pending_matches": len(fetch(cls.conn, "pending")),
        }
        return results

    @classmethod
    def _run_clean_db_rebuild_and_rollback(cls):
        """Independently rebuild S2 into a clean DB, verify SQL/dashboard views, then roll back."""
        s1_path = Path(cls.demo.batches["S1"].path)
        s2_path = Path(cls.demo.batches["S2"].path)
        s1_id = cls.demo.records["S1"]["snapshot_id"]
        s2_id = cls.demo.records["S2"]["snapshot_id"]
        s2_data = cls.demo.records["S2"]

        first_pub = publishing.publish_checked(
            cls.conn_rebuild,
            s2_path,
            historical=QA_EXPECTED_S2_TOTALS,
            unified=QA_EXPECTED_S2_TOTALS,
            data=s2_data,
        )
        second_pub = publishing.publish_checked(
            cls.conn_rebuild,
            s2_path,
            historical=QA_EXPECTED_S2_TOTALS,
            unified=QA_EXPECTED_S2_TOTALS,
            data=s2_data,
        )

        # Direct independent SQL aggregation on serving.unified.
        unified_rows = fetch(cls.conn_rebuild, "unified")
        distinct_all = {(r["shard"], r["match_id"]) for r in unified_rows}
        distinct_steam = {(r["shard"], r["match_id"]) for r in unified_rows if r["shard"] == "steam"}
        distinct_kakao = {(r["shard"], r["match_id"]) for r in unified_rows if r["shard"] == "kakao"}
        sql_hits = sum(r["n"] for r in unified_rows if r["metric"] == "team_damage")
        sql_kills = sum(r["n"] for r in unified_rows if r["metric"] == "team_kills")
        sql_damage = sum((r["value"] for r in unified_rows if r["metric"] == "team_damage"), Decimal(0))

        # Independent dashboard read_snapshot + Steam fallback filter checks.
        snap = read_snapshot(cls.conn_rebuild)
        ov_all = overview(snap)
        hi_all = history(snap)
        ov_steam = overview(snap, Filters(source="steam"))
        hi_steam = history(snap, Filters(source="steam"))
        ov_tourn = overview(snap, Filters(source="tournament"))
        tourn = load_tournaments(cls.conn_rebuild)

        s2_state = {
            "active_is_s2": current(cls.conn_rebuild)["snapshot_id"] == s2_id,
            "first_reused": first_pub.reused,
            "second_reused": second_pub.reused,
            "historical": publishing.historical_totals(cls.conn_rebuild),
            "unified": publishing.unified_totals(cls.conn_rebuild),
            "recent_count": len(fetch(cls.conn_rebuild, "recent")),
            "sql_matches": len(distinct_all),
            "sql_steam_matches": len(distinct_steam),
            "sql_kakao_matches": len(distinct_kakao),
            "sql_hits": sql_hits,
            "sql_kills": sql_kills,
            "sql_damage": publishing.plain(sql_damage),
            "dashboard_all": [ov_all.match_count, hi_all.match_count],
            "dashboard_steam": [ov_steam.match_count, hi_steam.match_count],
            "dashboard_tournament": ov_tourn.match_count,
            "tournament_reason": tourn.reason,
            "tournament_matches": len(tourn.matches),
            "tournament_steam_count": tourn.steam_count,
        }

        # Rollback on clean DB (no path A recent rows): BOTH historical and unified revert to S1.
        publishing.rollback(cls.conn_rebuild, s1_path)
        after_rb = {
            "active_is_s1": current(cls.conn_rebuild)["snapshot_id"] == s1_id,
            "historical": publishing.historical_totals(cls.conn_rebuild),
            "unified": publishing.unified_totals(cls.conn_rebuild),
            "recent_count": len(fetch(cls.conn_rebuild, "recent")),
        }
        return {"s2": s2_state, "after_rollback": after_rb}

    def test_ac1_live_runtime_locks_and_manifest_cli_end_to_end(self):
        """AC1: live runtime matches locks/, generated manifest passes preflight and blocks cleanly."""
        self.assertEqual(self.version_diffs, [])

        # Every ADR 010 matrix component must be present in live smoke versions.
        for path in QA_REQUIRED_MATRIX_PATHS:
            cur = self.versions
            for key in path:
                self.assertIn(key, cur)
                cur = cur[key]
            self.assertTrue(isinstance(cur, str) and cur)

        # CLI preflight on generated manifest + live demo Bronze & S2 batch exits 0.
        s2_batch = Path(self.demo.batches["S2"].path)
        code, stdout, stderr = _cli_release(
            "preflight",
            self.manifest_path,
            "--data-root",
            self.demo.data,
            "--batch",
            s2_batch,
        )
        self.assertEqual(code, 0, stderr)
        self.assertIn("checksum ok: bronze", stdout)
        self.assertIn("checksum ok: batch", stdout)

        # CR-015-01 via CLI on real generated manifest: tamper ONLY batch_manifest_sha256 -> exit 2.
        tampered = copy.deepcopy(self.manifest)
        tampered["data"]["batch_manifest_sha256"] = "0" * 64
        tampered_path = self.work / "tampered-manifest.json"
        tampered_path.write_text(json.dumps(tampered), encoding="utf-8")
        code, _, stderr = _cli_release(
            "preflight",
            tampered_path,
            "--data-root",
            self.demo.data,
            "--batch",
            s2_batch,
        )
        self.assertEqual(code, 2)
        self.assertIn("batch_manifest_sha256", stderr)

        # CLI check on generated manifest exits 1 with the exact expected NOT RUN blockers.
        code, stdout, stderr = _cli_release("check", self.manifest_path)
        self.assertEqual(code, 1, stderr)
        self.assertIn("release blocked", stdout)
        blockers = release.validate(self.manifest)
        self.assertEqual({b.partition(":")[0] for b in blockers}, QA_EXPECTED_DEMO_BLOCKERS)

        # Filling in synthetic commit SHA and PASS for the NOT RUN gates makes check exit 0.
        completed = copy.deepcopy(self.manifest)
        passed = {"status": "PASS", "source": "qa-synthetic-gate"}
        completed["release"]["commit_sha"] = "d" * 40
        completed["runtime"]["transitive_packages"] = passed
        completed["compatibility"]["compose_services"] = passed
        completed["benchmark"]["results"] = passed
        completed["evidence"] = dict.fromkeys(completed["evidence"], passed)
        completed_path = self.work / "completed-manifest.json"
        completed_path.write_text(json.dumps(completed), encoding="utf-8")
        code, stdout, stderr = _cli_release("check", completed_path)
        self.assertEqual(code, 0, stderr)
        self.assertIn("all mandatory evidence is present", stdout)

        # Manifest must never expose DSN credentials, API keys, or telemetry URLs.
        manifest_text = self.manifest_path.read_text("utf-8")
        for forbidden in ("https://", "http://", "postgresql://", "postgres://"):
            self.assertNotIn(forbidden, manifest_text)

        _evidence(
            "AC1_live_smoke",
            version_diffs=len(self.version_diffs),
            python=self.versions["python"],
            spark=self.versions["spark"],
            kafka_broker=self.versions["kafka_broker"],
            postgresql=self.versions["postgresql"],
            blockers=len(blockers),
            storage_s1_bronze=self.demo.records["S1"]["bronze"]["bytes"],
            storage_s2_bronze=self.demo.records["S2"]["bronze"]["bytes"],
            storage_s1_batch=self.demo.records["S1"]["batch"]["bytes"],
            storage_s2_batch=self.demo.records["S2"]["batch"]["bytes"],
        )

    def test_ac2_offline_runbook_steps_sql_and_steam_fallback(self):
        """AC2: all offline steps match independent oracles, SQL counts, and Steam fallback."""
        self.assertEqual(tuple(self.demo.actual), STEPS)
        for step in ("history", "path_a", "cover", "path_b", "steam_fallback"):
            with self.subTest(step=step):
                self.assertEqual(self.demo.actual[step], QA_EXPECTED_STEPS[step])

        # Cross-check independent SQL & dashboard totals on clean rebuilt S2 database.
        s2 = self.clean_rebuild["s2"]
        self.assertEqual(s2["sql_matches"], 30)
        self.assertEqual(s2["sql_steam_matches"], QA_EXPECTED_STEAM_MATCHES_S2)
        self.assertEqual(s2["sql_kakao_matches"], QA_EXPECTED_KAKAO_MATCHES_S2)
        self.assertEqual(s2["sql_hits"], 70)
        self.assertEqual(s2["sql_kills"], 3)
        self.assertEqual(s2["sql_damage"], "755")
        self.assertEqual(s2["dashboard_all"], [30, 30])
        self.assertEqual(s2["dashboard_steam"], [28, 28])
        self.assertEqual(s2["dashboard_tournament"], 0)
        self.assertEqual(s2["tournament_reason"], "no_verified_link")
        self.assertEqual(s2["tournament_matches"], 0)
        self.assertEqual(s2["tournament_steam_count"], QA_EXPECTED_STEAM_MATCHES_S2)

        _evidence(
            "AC2_totals",
            s1=self.demo.actual["history"]["historical"],
            path_a_unified=self.demo.actual["path_a"]["unified"],
            s2=self.demo.actual["cover"]["historical"],
            steam_matches=s2["sql_steam_matches"],
            path_b_sessions=self.demo.actual["path_b"]["sessions"],
            dashboard_pages=self.demo.actual["steam_fallback"]["pages"],
        )

    def test_ac3_restart_rebuild_and_cr015_01_live_checksum_gates(self):
        """AC3: checkpoint restart, clean snapshot rebuild, and bad checksum rejection before publish."""
        for step in ("bad_checksum", "path_b", "rebuild"):
            with self.subTest(step=step):
                self.assertEqual(self.demo.actual[step], QA_EXPECTED_STEPS[step])
        self.assertGreater(self.demo.backlog_after_stop, 0)

        # Clean DB rebuild from S2 snapshot matches exact S2 totals and idempotent reuse.
        s2 = self.clean_rebuild["s2"]
        self.assertTrue(s2["active_is_s2"])
        self.assertFalse(s2["first_reused"])
        self.assertTrue(s2["second_reused"])
        self.assertEqual(s2["historical"], QA_EXPECTED_S2_TOTALS)
        self.assertEqual(s2["unified"], QA_EXPECTED_S2_TOTALS)
        self.assertEqual(s2["recent_count"], 0)

        # Live DB refusal checks with S1 active: zero state or generation change on any error.
        self.assertTrue(self.live_refusals["initial_active_is_s1"])
        expected_errors = {
            "cr015_01_bad_manifest_sha256": "ReleaseError",
            "cr015_01_bad_snapshot_id": "ReleaseError",
            "cr015_01_bad_batch_id": "ReleaseError",
            "cr015_01_bad_reference_sha256": "ReleaseError",
            "bad_parquet_checksum": "InvalidInput",
            "wrong_historical_totals": "CheckFailed",
        }
        for case, err_name in expected_errors.items():
            with self.subTest(live_refusal=case):
                got = self.live_refusals[case]
                self.assertEqual(got["error"], err_name)
                self.assertTrue(got["canonical_unchanged"])
                self.assertTrue(got["generation_unchanged"])
                self.assertTrue(got["active_is_s1"])

        _evidence(
            "AC3_recovery_and_gates",
            backlog_after_stop=self.demo.backlog_after_stop,
            backlog_after_restart=self.demo.actual["path_b"]["backlog_after_restart"],
            rebuild_equal=self.demo.actual["rebuild"]["batch_equal"],
            clean_db_reused=s2["second_reused"],
            cr015_01_live_refused=self.live_refusals["cr015_01_bad_manifest_sha256"],
        )

    def test_ac4_rollback_auto_manual_and_release_metadata(self):
        """AC4: automatic and manual rollback preserve exact totals; limits & NOT RUN recorded."""
        for step in ("failed_check", "rollback"):
            with self.subTest(step=step):
                self.assertEqual(self.demo.actual[step], QA_EXPECTED_STEPS[step])

        # Refusals for missing/wrong previous batch leave active S1, checksum, and generation untouched.
        for case in ("missing_previous_batch", "wrong_previous_batch"):
            with self.subTest(previous_guard=case):
                got = self.live_refusals[case]
                self.assertEqual(got["error"], "ReleaseError")
                self.assertTrue(got["canonical_unchanged"])
                self.assertTrue(got["generation_unchanged"])
                self.assertTrue(got["active_is_s1"])

        # Auto-rollback after unified mismatch performs two pointer flips (S1 -> S2 -> S1),
        # restoring S1 pointer, historical (S1), unified (S1 + recent F010 = S2), and generation + 2.
        auto_rb = self.live_refusals["auto_rollback_on_unified_mismatch"]
        self.assertEqual(auto_rb["error"], "CheckFailed")
        self.assertTrue(auto_rb["active_is_s1"])
        self.assertEqual(auto_rb["after_generation"], auto_rb["before_generation"] + 2)
        self.assertEqual(auto_rb["generation_delta"], 2)
        self.assertEqual(auto_rb["historical"], QA_EXPECTED_S1_TOTALS)
        self.assertEqual(auto_rb["unified"], QA_EXPECTED_S2_TOTALS)
        self.assertEqual(auto_rb["recent_matches"], 1)
        self.assertEqual(auto_rb["pending_matches"], 0)

        # Clean DB manual rollback (without path A recent rows): historical AND unified revert to S1.
        clean_rb = self.clean_rebuild["after_rollback"]
        self.assertTrue(clean_rb["active_is_s1"])
        self.assertEqual(clean_rb["historical"], QA_EXPECTED_S1_TOTALS)
        self.assertEqual(clean_rb["unified"], QA_EXPECTED_S1_TOTALS)
        self.assertEqual(clean_rb["recent_count"], 0)

        # Generated release manifest points rollback metadata to S1 and records NOT RUN items.
        self.assertEqual(
            self.manifest["rollback"]["previous_snapshot_id"],
            self.demo.records["S1"]["snapshot_id"],
        )
        self.assertEqual(
            self.manifest["rollback"]["previous_batch_id"],
            self.demo.records["S1"]["batch_id"],
        )
        self.assertEqual(self.manifest["rollback"]["procedure"], "docs/release/runbook.md")
        self.assertTrue(self.manifest["limits"])
        self.assertEqual(self.manifest["compatibility"]["compose_services"]["status"], "NOT RUN")
        self.assertEqual(self.manifest["benchmark"]["results"]["status"], "NOT RUN")

        _evidence(
            "AC4_rollback",
            main_db_after_rollback=self.demo.actual["rollback"],
            clean_db_after_rollback=clean_rb,
            auto_rollback=auto_rb,
            not_run_items=[
                "real_snapshot",
                "real_tournament",
                "compose_services",
                "benchmark_results",
            ],
        )


if __name__ == "__main__":
    unittest.main()
