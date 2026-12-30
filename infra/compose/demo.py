"""Demo of the runbook on fixture F015, with real Kafka, Go, Spark and PostgreSQL.

Needs the offline runtime `integration`, see docs/release/runbook.md:

    python -B /opt/offline.py -m infra.compose.demo --output /demo

Synthetic data only. Every step is compared with docs/release/expected.json. The output
directory must be empty and outside Git. It gets steps.json, release-manifest.json and
the data of the run. Exit codes: 0 all steps agree, 1 a step or a version differs.

services() is a context manager for (spark, conn, dsn) with its own database.
Demo(work, spark, conn, dsn).run() fills actual, one entry for each of STEPS.
"""

import argparse
import json
import os
import shutil
import sys
import tempfile
import uuid
from contextlib import closing, contextmanager
from pathlib import Path
from unittest import mock

from psycopg import conninfo, sql
from pyspark.errors import StreamingQueryException
from pyspark.sql import SparkSession

from apps.dashboard import history, overview, read_snapshot
from apps.dashboard.live import load_live
from apps.dashboard.tournament import load_tournaments
from benchmarks import f014, flow, kafka_io
from benchmarks.repeat import BenchmarkError
from infra.compose import publishing, release, runtime_lock
from infra.compose.release import FAIL, PASS, not_run
from pipelines import normalize
from pipelines.spark import BATCH_VERSION, run_batch
from pipelines.stream import (
    INCREMENTAL,
    SIMULATION,
    TOPICS,
    StreamConfig,
    open_ledger,
    run_stream,
)
from pipelines.stream.contract import METRIC_VERSION, SCHEMA_VERSION
from services.serving import (
    InvalidInput,
    canonical_state,
    connect,
    current,
    fetch,
    install,
    publish_recent,
    read_ledger,
    write_sessions,
)
from services.serving.contract import LAYOUT

ROOT = Path(__file__).resolve().parents[2]
EXPECTED = ROOT / "docs/release/expected.json"
STEPS = ("history", "path_a", "bad_checksum", "failed_check", "cover", "path_b",
         "steam_fallback", "rebuild", "rollback")
REPLAYS = ("f007", "f009")
PLANNED_TAG = "v0.1.0"  # a proposal, nothing creates it


class Interrupted(Exception):
    pass


def evidence(topic, **values):
    print("\nEVIDENCE " + json.dumps({"topic": topic, **values}, default=str,
                                     separators=(",", ":")), flush=True)


@contextmanager
def services():
    """One Spark session and a database that is dropped at the end."""
    name = "wwdm_demo_" + uuid.uuid4().hex
    with closing(connect()) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            dsn = conninfo.make_conninfo(os.environ["WWDM_PG_DSN"], dbname=name)
            with closing(connect(dsn)) as conn:
                install(conn)
                spark = SparkSession.builder.master("local[2]") \
                    .appName("wwdm-demo") \
                    .config("spark.ui.showConsoleProgress", "false").getOrCreate()
                try:
                    spark.sparkContext.setLogLevel("ERROR")
                    yield spark, conn, dsn
                finally:
                    spark.stop()
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(
                sql.Identifier(name)))


def flip_byte(path):
    raw = bytearray(Path(path).read_bytes())
    raw[len(raw) // 2] ^= 1
    Path(path).write_bytes(raw)


def refused(error, action, *args, **kwargs):
    try:
        action(*args, **kwargs)
    except error:
        return "refused"
    return "accepted"


def open_pages(dsn):
    """Run both Streamlit apps on the database. Returns what went wrong."""
    from streamlit.testing.v1 import AppTest

    found = {"exceptions": 0, "errors": 0}

    def note(app):
        found["exceptions"] += len(app.exception)
        found["errors"] += len(app.error)

    with mock.patch.dict(os.environ, {"WWDM_PG_DSN": dsn}):
        folder = ROOT / "apps/dashboard"
        note(AppTest.from_file(str(folder / "app.py"), default_timeout=120).run())
        app = AppTest.from_file(str(folder / "match_app.py"), default_timeout=120).run()
        note(app)
        note(app.radio(key="match_area").set_value("Trận mô phỏng").run())
    return found


class Demo:
    def __init__(self, work, spark, conn, dsn):
        self.work, self.spark = Path(work).resolve(), spark
        self.conn, self.dsn = conn, dsn
        self.kafka = os.environ["WWDM_KAFKA"]
        self.data, self.manifests = self.work / "data", self.work / "manifests"
        self.expected = release.load_json(EXPECTED)["steps"]
        self.actual, self.batches, self.labels = {}, {}, {}
        self.records = {}  # section "data" of a release manifest for S1 and S2

    def run(self):
        self.manifests.mkdir(parents=True)
        self.publisher = kafka_io.build_publisher(ROOT, self.work / "publisher")
        kafka_io.create_topics(self.kafka, {topic: 3 for topic in TOPICS.values()})
        f014.build(self.data)
        for name in STEPS:
            facts = getattr(self, name)() or {}
            self.actual[name] = {**self.state(), **facts}
        return self

    def differences(self):
        return {name: {"expected": self.expected.get(name), "actual": found}
                for name, found in self.actual.items()
                if found != self.expected.get(name)}

    def state(self):
        return {
            "active": self.labels[current(self.conn)["snapshot_id"]],
            "historical": publishing.historical_totals(self.conn),
            "unified": publishing.unified_totals(self.conn),
            "recent_matches": len({(row["shard"], row["match_id"])
                                   for row in fetch(self.conn, "recent")}),
            "pending_matches": len(fetch(self.conn, "pending"))}

    # Tools

    def build(self, label, folder="batches", silver="silver"):
        """Check Bronze, then compute reference and batch from it."""
        release.preflight(self.data, self.bronze)
        reference = normalize.normalize_snapshot(self.data, self.work / silver)
        batch = run_batch(self.spark, self.data, reference.path, self.work / folder)
        self.labels[batch.manifest["snapshot_id"]] = label
        return batch

    def record(self, batch):
        """What a release manifest says about the batch and its Bronze."""
        path = Path(batch.path)
        return {
            **{name: batch.manifest[name] for name in (
                "snapshot_id", "batch_id", "reference_manifest_sha256")},
            "batch_manifest_sha256": release.file_sha256(path / "manifest.json"),
            "bronze": self.bronze, "batch": release.describe(path)}

    def publish(self, step, path, data, previous=None, **changes):
        want = self.expected[step]
        return publishing.publish_checked(
            self.conn, path, historical=want["historical"],
            unified={**want["unified"], **changes}, previous=previous, data=data)

    def send(self, mode, match_id, speed=None, extra=()):
        return kafka_io.finish_publisher(kafka_io.start_publisher(
            self.publisher, mode, match_id, data_root=self.data,
            manifest_dir=self.manifests, broker=self.kafka, speed=speed, extra=extra))

    def config(self, mode, generation):
        return StreamConfig(
            mode, self.kafka, self.work / "state", self.data, self.manifests,
            generation=generation, max_offsets_per_trigger=3, poll_s=0.2)

    def logical_state(self, config):
        with open_ledger(config) as ledger:
            return ledger.logical_state()

    def backlog(self, config):
        with open_ledger(config) as ledger:
            return flow.uncommitted(ledger.rows("batches"), flow.committed_batches(
                config.directory / "checkpoint"))

    # Steps

    def history(self):
        self.bronze = release.describe(self.data)
        self.batches["S1"] = self.build("S1")
        self.records["S1"] = self.record(self.batches["S1"])
        self.publish("history", self.batches["S1"].path, self.records["S1"])

    def path_a(self):
        f014.put_late(self.data, 20)
        self.bronze = release.describe(self.data)
        self.send(INCREMENTAL, f014.LATE[1])
        config = self.config(INCREMENTAL, "g1")
        run_stream(self.spark, config)
        publish_recent(self.conn, list(read_ledger(
            config.directory / "ledger.db", INCREMENTAL)))

    def bad_checksum(self):
        """F015: a damaged copy or a wrong record never replaces the snapshot S1."""
        self.batches["S2"] = self.build("S2")
        data = self.records["S2"] = self.record(self.batches["S2"])
        good, before = Path(self.batches["S2"].path), canonical_state(self.conn)
        bad_batch, bad_bronze = self.work / "bad-batch", self.work / "bad-bronze"
        shutil.copytree(good, bad_batch)
        flip_byte(next(iter(sorted(
            (bad_batch / "gold/contributions").rglob("*.parquet")))))
        shutil.copytree(self.data, bad_bronze)
        flip_byte(bad_bronze / "bronze/telemetry/steam/f007.json")
        return {
            "bad_bronze": refused(release.ReleaseError, release.preflight,
                                  bad_bronze, self.bronze),
            "bad_batch": refused(InvalidInput, self.publish, "cover", bad_batch, data,
                                 self.batches["S1"].path),
            # The batch is good, only the published checksum of its manifest is not.
            "bad_manifest_checksum": refused(
                release.ReleaseError, self.publish, "cover", good,
                {**data, "batch_manifest_sha256": "0" * 64}, self.batches["S1"].path),
            "canonical_unchanged": canonical_state(self.conn) == before}

    def failed_check(self):
        """Good files but wrong totals after the switch: the pointer goes back."""
        wrong = self.expected["cover"]["unified"]["matches"] + 1
        return {"publication": refused(
            publishing.CheckFailed, self.publish, "cover", self.batches["S2"].path,
            self.records["S2"], self.batches["S1"].path, matches=wrong)}

    def cover(self):
        self.publish("cover", self.batches["S2"].path, self.records["S2"],
                     self.batches["S1"].path)

    def path_b(self):
        """Replay, stop between ledger and checkpoint, continue the generation."""
        before = canonical_state(self.conn)
        for name in REPLAYS:
            self.send(SIMULATION, name, 30)
        config = self.config(SIMULATION, "g1")

        def stop(batch_id):
            if batch_id == 1:
                raise Interrupted

        stopped = refused(StreamingQueryException, run_stream, self.spark, config,
                          after_write=stop) == "refused"
        self.backlog_after_stop = self.backlog(config)
        run_stream(self.spark, config)
        self.replayed = self.logical_state(config)
        write_sessions(self.conn, list(read_ledger(
            config.directory / "ledger.db", SIMULATION)))
        self.sessions = load_live(self.conn)[0]
        return {
            "stopped_with_backlog": stopped and self.backlog_after_stop > 0,
            "backlog_after_restart": self.backlog(config),
            "sessions": {row["match_id"]: {
                "events": row["event_count"], "hits": row["hits"],
                "kills": row["kills"], "damage": publishing.plain(row["damage"])}
                for row in self.sessions},
            "canonical_unchanged": canonical_state(self.conn) == before}

    def steam_fallback(self):
        """Without evidence of a tournament, only the Steam areas have numbers."""
        found = load_tournaments(self.conn)
        view = read_snapshot(self.conn)
        return {
            "tournament_replay": refused(
                BenchmarkError, self.send, SIMULATION, "f007", 30, (
                    "--source", "tournament", "--shard", "tournament",
                    "--tournament-id", "unverified", "--sources-snapshot", "none")),
            "tournament_reason": found.reason,
            "tournament_matches": len(found.matches),
            "steam_matches": found.steam_count,
            "session_sources": sorted({row["source_type"] for row in self.sessions}),
            "sessions_with_tournament": sum(
                row["tournament_id"] is not None for row in self.sessions),
            "page_matches": [overview(view).match_count, history(view).match_count],
            "pages": open_pages(self.dsn)}

    def rebuild(self):
        """Lost ledger: a new generation. Lost batch: again from checked Bronze."""
        config = self.config(SIMULATION, "g2")
        run_stream(self.spark, config)
        again = self.build("S2", "rebuilt-batches", "rebuilt-silver")
        first = self.batches["S2"].manifest

        def logical(manifest):
            return manifest["snapshot_id"], {
                name: (table["rows"], table["digest"])
                for name, table in manifest["tables"].items()}

        return {
            "ledger_equal": self.logical_state(config) == self.replayed,
            "batch_equal": logical(again.manifest) == logical(first),
            "publication_reused": self.publish(
                "cover", again.path, self.record(again)).reused}

    def rollback(self):
        publishing.rollback(self.conn, self.batches["S1"].path)

    # Release

    def release_manifest(self, versions, lock):
        """Manifest of this run. What only the controller or QA know is NOT RUN."""
        previous = self.records["S1"]
        source = "python -m infra.compose.demo"
        tested = {"status": PASS, "source": source} if not self.differences() else {
            "status": FAIL, "reason": "a step differs in " + source}
        return {
            "schema_version": release.SCHEMA_VERSION, "sample": False,
            "release": {
                "commit_sha": not_run("the runtime has no Git metadata"),
                "planned_tag": PLANNED_TAG},
            "data": self.records["S2"],
            "schemas": {
                "bronze": 1,  # schema_version of a pair manifest
                "silver": {"schema": normalize.SCHEMA_VERSION,
                           "transform": normalize.TRANSFORM_VERSION},
                "gold": BATCH_VERSION,
                "stream": {"schema": SCHEMA_VERSION, "metric": METRIC_VERSION},
                "serving": LAYOUT,
                "postgresql_migration": {
                    "path": "db/serving.sql",
                    "sha256": release.file_sha256(ROOT / "db/serving.sql")}},
            "configuration": list(release.CONFIGURATION),
            "runtime": {
                "images": lock["images"], "versions": versions,
                "python_lock_sha256": release.file_sha256(ROOT / "locks/python.lock"),
                "runtime_lock_sha256":
                    release.file_sha256(ROOT / "locks/runtime.json"),
                "transitive_packages": not_run(
                    "only direct packages are pinned, see the smoke evidence")},
            "compatibility": {
                "spark_kafka": tested, "spark_restart": tested, "postgresql": tested,
                "compose_services": not_run(lock["not_run"]["compose_services"])},
            "benchmark": {
                "command": "python -m unittest discover -s benchmarks -p test_*.py -v",
                "report": "reports/benchmark.md",
                "results": not_run("the report has no accepted measurements yet")},
            "expected_totals": {"path": "docs/release/expected.json",
                                "sha256": release.file_sha256(EXPECTED)},
            "limits": ["synthetic fixture F015 only, no real snapshot",
                       "one node, no HA, see docs/release/runbook.md"],
            "rollback": {
                "previous_snapshot_id": previous["snapshot_id"],
                "previous_batch_id": previous["batch_id"],
                "procedure": "docs/release/runbook.md"},
            "evidence": {name: not_run("recorded by the controller and QA")
                         for name in release.FIELDS["evidence"]}}


def smoke(spark, conn):
    """(lock, versions, differences) of the running services."""
    lock, packages = runtime_lock.read_locks()
    versions = runtime_lock.runtime_versions(spark, conn, packages)
    return lock, versions, runtime_lock.version_differences(lock, packages, versions)


def save(path, document):
    Path(path).write_text(json.dumps(document, indent=1, sort_keys=True,
                                     default=str) + "\n", "utf-8")


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m infra.compose.demo")
    parser.add_argument("--output", help="empty directory outside Git")
    args = parser.parse_args(argv)
    with tempfile.TemporaryDirectory() as temporary:
        work = Path(args.output or temporary).resolve()
        work.mkdir(parents=True, exist_ok=True)
        if any(work.iterdir()) or any(
                (path / ".git").exists() for path in (work, *work.parents)):
            parser.error("the output must be empty and outside any Git work tree")
        with services() as (spark, conn, dsn):
            lock, versions, wrong = smoke(spark, conn)
            evidence("smoke", versions=versions, differences=wrong)
            if wrong:
                return 1
            demo = Demo(work, spark, conn, dsn).run()
            manifest = demo.release_manifest(versions, lock)
        for name in STEPS:
            evidence("step " + name, expected=demo.expected[name],
                     actual=demo.actual[name])
        blockers = release.validate(manifest)
        save(work / "steps.json", demo.actual)
        save(work / "release-manifest.json", manifest)
        evidence("release", blockers=blockers)
        return 1 if demo.differences() else 0


if __name__ == "__main__":
    sys.exit(main())
