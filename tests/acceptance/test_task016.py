"""Independent acceptance QA suite for WWDM TASK-016.

Expected outcomes are derived independently from tasks/TASK-016.md,
services/collector.md, docs/architecture/data-model.md,
docs/product/analytics.md, docs/testing/test-strategy.md, CR-016-01, and QA-016-01.

- Synthetic fixtures (temp dirs only, no Spark/PostgreSQL) cover AC1/AC2/AC4
  negative, boundary, and counterexample cases, including CR-016-01.
- Real offline Steam snapshot under WWDM_REAL_ROOT (read-only) covers AC1-AC4
  end-to-end with one Spark local[2] session (console progress and event log
  explicitly disabled for QA-016-01 isolation) and one disposable PostgreSQL
  database on WWDM_PG_DSN.
- Emits exactly one EVIDENCE REAL016 line (flush=True) after independent
  reconciliation succeeds. Never prints raw match IDs, paths, URLs, or secrets.
"""

import hashlib
import json
import os
import re
import stat
import tempfile
import unittest
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock
from urllib.parse import urlsplit

from psycopg import conninfo, sql
from pyspark.sql import SparkSession

from apps.dashboard import Filters, figure, history, options, overview, read_snapshot
from benchmarks import real016
from benchmarks.real016 import RealDataError
from pipelines.normalize.contract import KNOWN_EVENTS, UNKNOWN
from pipelines.spark import GOLD_SCHEMAS, read_batch_table
from services.serving import canonical_state, current, load_batch, publish_snapshot

_QA_SAFE_COMPONENT = re.compile(r"^[A-Za-z0-9_-]+$")
_QA_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_QA_TIME = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})"
    r"(?:\.([0-9]{1,30}))?(?:Z|([+-])([0-9]{2}):([0-9]{2}))"
)
_QA_EPOCH = datetime(1970, 1, 1)
_QA_CONTROL = re.compile(r"[\x00-\x1f\x7f]")
_QA_HOST = re.compile(
    r"""(?:[A-Za-z0-9\-_.~!$&'()*+,;=:\[\]<>"]|[^\x00-\x7f]"""
    r"""|%25|%[89A-Fa-f][0-9A-Fa-f])+"""
)
_QA_BAD_ESCAPE = re.compile(r"%(?![0-9A-Fa-f]{2})")
_QA_EVIDENCE_RE = re.compile(
    r"^EVIDENCE REAL016 bronze=(\d+) silver=(\d+) gold=(\d+) serving=(\d+) "
    r"dashboard=(\d+) events=(\d+) rejected=(\d+) gold_rows=(\d+) kills=(\d+) "
    r"mismatches=0$"
)


def _qa_parse_json(raw):
    """Strict UTF-8 JSON parser rejecting NaN/Infinity per contract."""

    def _reject(token):
        raise ValueError("non-standard JSON constant: " + token)

    return json.loads(raw.decode("utf-8"), parse_constant=_reject)


def _qa_text(value):
    return value if isinstance(value, str) and value.strip() else None


def _qa_dict(value):
    return value if isinstance(value, dict) else {}


def _qa_parse_instant(value):
    """Independent RFC3339 UTC parser returning (utc_text, (seconds, frac)) or None."""
    match = _QA_TIME.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        return None
    year, month, day, hour, minute, second = map(int, match.groups()[:6])
    digits, sign, zh, zm = match.groups()[6:]
    offset = timedelta()
    if sign:
        if int(zh) > 23 or int(zm) > 59:
            return None
        offset = timedelta(hours=int(zh), minutes=int(zm))
        if sign == "-":
            offset = -offset
    try:
        moment = datetime(year, month, day, hour, minute, second) - offset
    except (ValueError, OverflowError):
        return None
    utc_text = moment.isoformat() + ("." + digits if digits else "") + "Z"
    secs = (moment - _QA_EPOCH) // timedelta(seconds=1)
    return utc_text, (secs, (digits or "").rstrip("0"))


def _qa_valid_https_url(url):
    """Independent URL check matching Go net/url.Parse + isPlainHTTPS."""
    if not isinstance(url, str) or not url or url.startswith(" ") or _QA_CONTROL.search(url):
        return False
    try:
        parts = urlsplit(url)
        _ = parts.port
    except ValueError:
        return False
    return bool(
        parts.scheme == "https"
        and parts.hostname
        and parts.username is None
        and _QA_HOST.fullmatch(parts.netloc)
        and not _QA_BAD_ESCAPE.search(parts.path + "#" + parts.fragment)
    )


def _qa_write_synthetic_pair(
    root,
    match_id,
    *,
    shard="steam",
    doc_id=None,
    shard_id=None,
    url="https://telemetry.example/qa-secret-object.json",
    telemetry=None,
    match_doc=None,
    manifest_overrides=None,
    created_at="2026-12-01T00:00:00Z",
):
    """Independent Bronze pair builder for synthetic negative tests only."""
    if match_doc is None:
        match_doc = {
            "data": {
                "type": "match",
                "id": match_id if doc_id is None else doc_id,
                "attributes": {
                    "createdAt": created_at,
                    "gameMode": "squad-fpp",
                    "mapName": "Erangel_Main",
                    "shardId": shard if shard_id is None else shard_id,
                    "duration": 1200,
                },
                "relationships": {
                    "assets": {"data": [{"type": "asset", "id": "qa-asset-1"}]}
                },
            },
            "included": [
                {
                    "type": "asset",
                    "id": "qa-asset-1",
                    "attributes": {"URL": url},
                },
                {
                    "type": "participant",
                    "id": "p-1",
                    "attributes": {"stats": {"playerId": "account.qa1", "timeSurvived": 300}},
                },
                {
                    "type": "participant",
                    "id": "p-2",
                    "attributes": {"stats": {"playerId": "account.qa2", "timeSurvived": 200}},
                },
                {
                    "type": "roster",
                    "id": "r-1",
                    "attributes": {"stats": {"teamId": 1, "rank": 1}},
                    "relationships": {
                        "participants": {"data": [{"type": "participant", "id": "p-1"}]}
                    },
                },
                {
                    "type": "roster",
                    "id": "r-2",
                    "attributes": {"stats": {"teamId": 2, "rank": 2}},
                    "relationships": {
                        "participants": {"data": [{"type": "participant", "id": "p-2"}]}
                    },
                },
            ],
        }
    if telemetry is None:
        telemetry = [
            {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"},
            {"_T": "LogMatchEnd", "_D": "2026-12-01T00:01:00Z"},
        ]

    match_bytes = json.dumps(match_doc, separators=(",", ":")).encode("utf-8")
    telemetry_bytes = json.dumps(telemetry, separators=(",", ":")).encode("utf-8")
    manifest = {
        "schema_version": 1,
        "shard": shard,
        "match_id": match_id,
        "fetched_at": "2026-12-01T01:00:00Z",
        "match_bytes": len(match_bytes),
        "telemetry_bytes": len(telemetry_bytes),
        "match_sha256": hashlib.sha256(match_bytes).hexdigest(),
        "telemetry_sha256": hashlib.sha256(telemetry_bytes).hexdigest(),
        "telemetry_verification": "asset_link",
        "status": "complete",
    }
    if manifest_overrides:
        manifest.update(manifest_overrides)
    manifest_bytes = json.dumps(manifest, separators=(",", ":")).encode("utf-8")

    for kind, payload in (
        ("matches", match_bytes),
        ("telemetry", telemetry_bytes),
        ("manifests", manifest_bytes),
    ):
        directory = Path(root) / "bronze" / kind / shard
        directory.mkdir(parents=True, exist_ok=True)
        (directory / f"{match_id}.json").write_bytes(payload)


def _qa_bronze_fingerprint(root):
    """Directory state snapshot of Bronze (paths, sizes, mtimes) to prove read-only."""
    bronze = Path(root) / "bronze"
    state = []
    for dirpath, dirnames, filenames in os.walk(bronze, followlinks=False):
        dirnames.sort()
        filenames.sort()
        rel_dir = os.path.relpath(dirpath, bronze)
        for name in filenames:
            full = os.path.join(dirpath, name)
            st = os.lstat(full)
            state.append((rel_dir, name, st.st_mode, st.st_size, st.st_mtime_ns))
    return tuple(state)


def _qa_eval_roster(included):
    """Independent contract validation of roster_valid and unique account->team map."""
    problems = set()

    def collect(kind):
        found = {}
        conflicts = set()
        for item in included:
            if not isinstance(item, dict) or item.get("type") != kind:
                continue
            item_id = _qa_text(item.get("id"))
            if item_id is None:
                problems.add(kind + "_without_id")
            elif item_id in found and found[item_id] != item:
                conflicts.add(item_id)
            else:
                found[item_id] = item
        if conflicts:
            problems.add(kind + "_conflict")
        return {k: v for k, v in found.items() if k not in conflicts}

    people = collect("participant")
    rosters = collect("roster")
    if not people:
        problems.add("empty_participants")
    if not rosters:
        problems.add("empty_rosters")

    team_of_roster = {}
    for rid, roster in rosters.items():
        stats = _qa_dict(_qa_dict(roster.get("attributes")).get("stats"))
        tid = stats.get("teamId")
        team_of_roster[rid] = str(tid) if type(tid) is int and tid > 0 else None

    uses = Counter(team_of_roster.values())
    if uses[None]:
        problems.add("roster_without_team")
    if any(n > 1 for tid, n in uses.items() if tid is not None):
        problems.add("duplicate_team")

    teams_of_person = {}
    for rid, roster in rosters.items():
        tid = team_of_roster[rid]
        if uses[tid] > 1:
            tid = None
        rel_data = _qa_dict(_qa_dict(roster.get("relationships")).get("participants")).get("data")
        members = sorted(
            {
                _qa_text(_qa_dict(ref).get("id"))
                for ref in (rel_data if isinstance(rel_data, list) else ())
            }
            - {None}
        )
        for pid in members:
            if pid not in people:
                problems.add("roster_unknown_participant")
                continue
            teams_of_person.setdefault(pid, []).append(tid)

    accounts = {}
    for pid, person in people.items():
        stats = _qa_dict(_qa_dict(person.get("attributes")).get("stats"))
        acc = _qa_text(stats.get("playerId"))
        if acc is not None:
            accounts.setdefault(acc, set()).add(pid)
        cnt = len(teams_of_person.get(pid, ()))
        if cnt == 0:
            problems.add("participant_without_roster")
        elif cnt > 1:
            problems.add("participant_in_many_rosters")

    roster_valid = len(problems) == 0
    account_team = {}
    if roster_valid:
        for acc, pids in accounts.items():
            if len(pids) == 1:
                pid = next(iter(pids))
                teams = teams_of_person.get(pid, ())
                if len(teams) == 1 and teams[0] is not None:
                    account_team[acc] = teams[0]
    return roster_valid, account_team


def _qa_scan_real_bronze(real_root):
    """Independently inspect and compute QA oracle directly from real Bronze files.

    Never imports or invokes benchmarks.real016, benchmarks.reconcile, or
    pipelines.normalize.transform. Streams one match at a time to bound memory.
    """
    root = Path(real_root)
    bronze = root / "bronze"
    if not os.path.lexists(bronze) or not stat.S_ISDIR(os.lstat(bronze).st_mode):
        raise AssertionError("WWDM_REAL_ROOT lacks regular bronze directory")

    sets = {}
    for kind in ("manifests", "matches", "telemetry"):
        kdir = bronze / kind
        if not os.path.lexists(kdir) or not stat.S_ISDIR(os.lstat(kdir).st_mode):
            raise AssertionError(f"bronze/{kind} is missing or not a directory")
        shards = [p for p in kdir.iterdir() if not p.name.startswith(".")]
        for sdir in shards:
            if stat.S_ISLNK(os.lstat(sdir).st_mode):
                raise AssertionError(f"symlink found under bronze/{kind}")
            if stat.S_ISDIR(os.lstat(sdir).st_mode) and sdir.name != "steam":
                raise AssertionError(f"unexpected shard directory under bronze/{kind}")
        sdir = kdir / "steam"
        if not os.path.lexists(sdir) or not stat.S_ISDIR(os.lstat(sdir).st_mode):
            raise AssertionError(f"bronze/{kind}/steam is missing or not a directory")
        ids = set()
        for entry in sdir.iterdir():
            if entry.suffix != ".json":
                continue
            st = os.lstat(entry)
            if not stat.S_ISREG(st.st_mode):
                raise AssertionError(f"non-regular file found under bronze/{kind}/steam")
            if not _QA_SAFE_COMPONENT.fullmatch(entry.stem):
                raise AssertionError(f"unsafe match filename under bronze/{kind}/steam")
            ids.add(entry.stem)
        sets[kind] = ids

    if not sets["manifests"]:
        raise AssertionError("real Bronze snapshot has N=0 manifests")
    if sets["manifests"] != sets["matches"] or sets["manifests"] != sets["telemetry"]:
        raise AssertionError(
            f"Bronze file sets disagree: manifests={len(sets['manifests'])}, "
            f"matches={len(sets['matches'])}, telemetry={len(sets['telemetry'])}"
        )

    per_match = {}
    for match_id in sorted(sets["manifests"]):
        manifest_raw = (bronze / "manifests" / "steam" / f"{match_id}.json").read_bytes()
        match_raw = (bronze / "matches" / "steam" / f"{match_id}.json").read_bytes()
        telemetry_raw = (bronze / "telemetry" / "steam" / f"{match_id}.json").read_bytes()

        manifest = _qa_parse_json(manifest_raw)
        if not isinstance(manifest, dict):
            raise AssertionError("manifest is not a JSON object")
        fetched = _qa_parse_instant(manifest.get("fetched_at"))
        if (
            type(manifest.get("schema_version")) is not int
            or manifest["schema_version"] != 1
            or manifest.get("status") != "complete"
            or manifest.get("telemetry_verification") != "asset_link"
            or manifest.get("shard") != "steam"
            or manifest.get("match_id") != match_id
            or fetched is None
            or fetched[0].startswith("0001-01-01T00:00:00")
            or type(manifest.get("match_bytes")) is not int
            or manifest["match_bytes"] != len(match_raw)
            or manifest["match_bytes"] <= 0
            or type(manifest.get("telemetry_bytes")) is not int
            or manifest["telemetry_bytes"] != len(telemetry_raw)
            or manifest["telemetry_bytes"] <= 0
            or not isinstance(manifest.get("match_sha256"), str)
            or not _QA_SHA256.fullmatch(manifest["match_sha256"])
            or manifest["match_sha256"] != hashlib.sha256(match_raw).hexdigest()
            or not isinstance(manifest.get("telemetry_sha256"), str)
            or not _QA_SHA256.fullmatch(manifest["telemetry_sha256"])
            or manifest["telemetry_sha256"] != hashlib.sha256(telemetry_raw).hexdigest()
        ):
            raise AssertionError("manifest validation or checksum failed on real Bronze")

        match_doc = _qa_parse_json(match_raw)
        data = _qa_dict(_qa_dict(match_doc).get("data"))
        if data.get("type") != "match" or data.get("id") != match_id:
            raise AssertionError("match document schema or id mismatch")
        attrs = _qa_dict(data.get("attributes"))
        if attrs.get("shardId") not in (None, "steam"):
            raise AssertionError("match document shard mismatch")

        refs = _qa_dict(_qa_dict(data.get("relationships")).get("assets")).get("data")
        included = match_doc.get("included")
        if not isinstance(refs, list) or not isinstance(included, (list, type(None))):
            raise AssertionError("match asset relationships or included schema invalid")
        wanted = set()
        for ref in refs:
            rmap = _qa_dict(ref)
            if not isinstance(rmap.get("type"), str) or _qa_text(rmap.get("id")) is None:
                raise AssertionError("match asset ref invalid")
            if rmap["type"] == "asset":
                wanted.add(rmap["id"])
        urls_by_id = {}
        for item in included or ():
            imap = _qa_dict(item)
            u = _qa_text(_qa_dict(imap.get("attributes")).get("URL"))
            if imap.get("type") == "asset" and _qa_text(imap.get("id")) in wanted and u:
                urls_by_id.setdefault(imap["id"], set()).add(u)
        if not wanted or urls_by_id.keys() != wanted:
            raise AssertionError("match asset link unresolved")
        unique_urls = set().union(*urls_by_id.values())
        if len(unique_urls) != 1 or not _qa_valid_https_url(next(iter(unique_urls))):
            raise AssertionError("match asset URL ambiguous or invalid")

        roster_valid, account_team = _qa_eval_roster(included or ())

        telemetry = _qa_parse_json(telemetry_raw)
        if not isinstance(telemetry, list) or not telemetry:
            raise AssertionError("telemetry is not a non-empty JSON array")
        known_found = False
        rejected = 0
        kills = 0 if roster_valid else None
        for ev in telemetry:
            if not isinstance(ev, dict):
                rejected += 1
                continue
            ev_type = _qa_text(ev.get("_T"))
            if ev_type in KNOWN_EVENTS:
                known_found = True
            ev_at = _qa_parse_instant(ev.get("_D"))
            if ev_type is None or ev_at is None:
                rejected += 1
                continue
            if ev_type == "LogPlayerKillV2" and roster_valid:
                k_acc = _qa_text(_qa_dict(ev.get("killer")).get("accountId"))
                v_acc = _qa_text(_qa_dict(ev.get("victim")).get("accountId"))
                if k_acc is not None and v_acc is not None and k_acc != v_acc:
                    kt = account_team.get(k_acc)
                    vt = account_team.get(v_acc)
                    if kt is not None and vt is not None and kt != vt:
                        kills += 1
        if not known_found:
            raise AssertionError("telemetry has no known event type")

        created = _qa_parse_instant(attrs.get("createdAt"))
        per_match[("steam", match_id)] = {
            "map": _qa_text(attrs.get("mapName")) or UNKNOWN,
            "mode": _qa_text(attrs.get("gameMode")) or UNKNOWN,
            "created_at": created[0] if created else None,
            "created_order": created[1] if created else None,
            "roster_valid": roster_valid,
            "events": len(telemetry),
            "rejected": rejected,
            "kills": kills,
        }

    return per_match


def _qa_serving_table_rows(conn):
    names = [
        name
        for (name,) in conn.execute(
            "SELECT table_name::text FROM information_schema.tables "
            "WHERE table_schema = 'serving' AND table_type = 'BASE TABLE' ORDER BY 1"
        )
    ]
    return {
        name: conn.execute(
            sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier("serving", name))
        ).fetchone()[0]
        for name in names
    }


def _qa_single_subdir(parent):
    dirs = [p for p in Path(parent).iterdir() if p.is_dir() and not p.name.startswith(".")]
    if len(dirs) != 1:
        raise AssertionError(f"expected 1 published subdir, got {len(dirs)}")
    return dirs[0]


class Task016TargetedNegativeAndBoundaryTest(unittest.TestCase):
    """Synthetic negative, boundary, and CR-016-01 regression checks (no Spark/PG)."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.bronze_root = self.root / "data"
        self.work_root = self.root / "work"
        _qa_write_synthetic_pair(self.bronze_root, "qa-secret-match-1")
        _qa_write_synthetic_pair(self.bronze_root, "qa-secret-match-2")

    def _bronze_path(self, kind, match_id="qa-secret-match-1", shard="steam"):
        return self.bronze_root / "bronze" / kind / shard / f"{match_id}.json"

    def _assert_stops_at_bronze(self, expected_code, count=1, root=None):
        """Corrupt Bronze must stop at stage 'bronze' with zero Spark/PG/work I/O."""
        spark, conn = mock.MagicMock(), mock.MagicMock()
        target_root = self.bronze_root if root is None else root
        with self.assertRaises(RealDataError) as ctx:
            real016.validate(spark, conn, target_root, self.work_root)
        self.assertEqual(ctx.exception.stage, "bronze")
        self.assertEqual(ctx.exception.counts, {expected_code: count})
        self.assertEqual(spark.mock_calls, [])
        self.assertEqual(conn.mock_calls, [])
        self.assertFalse(self.work_root.exists())
        msg = str(ctx.exception)
        for forbidden in ("qa-secret", "https://", "http://", str(self.root), "account."):
            self.assertNotIn(forbidden, msg)

    def test_ac1_empty_bronze_rejected_before_serving(self):
        empty_root = self.root / "empty_bronze"
        empty_root.mkdir()
        self._assert_stops_at_bronze("manifest: no_pairs", root=empty_root)

    def test_ac1_checksum_size_missing_orphan_and_manifest_corruption(self):
        cases = (
            (
                "match_byte_flipped",
                lambda: self._bronze_path("matches").write_bytes(
                    self._bronze_path("matches").read_bytes().replace(b"Erangel", b"Xrange1")
                ),
                "match: match_checksum_mismatch",
            ),
            (
                "telemetry_byte_flipped",
                lambda: self._bronze_path("telemetry").write_bytes(
                    self._bronze_path("telemetry").read_bytes().replace(b"00:01:00Z", b"00:01:01Z")
                ),
                "telemetry: telemetry_checksum_mismatch",
            ),
            (
                "manifest_wrong_byte_length",
                lambda: _qa_write_synthetic_pair(
                    self.bronze_root,
                    "qa-secret-match-1",
                    manifest_overrides={"telemetry_bytes": 1},
                ),
                "telemetry: telemetry_checksum_mismatch",
            ),
            (
                "missing_match_file",
                lambda: self._bronze_path("matches").unlink(),
                "match: match_missing",
            ),
            (
                "missing_telemetry_file",
                lambda: self._bronze_path("telemetry").unlink(),
                "telemetry: telemetry_missing",
            ),
            (
                "orphan_match_without_manifest",
                lambda: self._bronze_path("matches", "qa-secret-orphan").write_bytes(b"{}"),
                "match: without_manifest",
            ),
            (
                "orphan_telemetry_without_manifest",
                lambda: self._bronze_path("telemetry", "qa-secret-orphan").write_bytes(b"[]"),
                "telemetry: without_manifest",
            ),
            (
                "manifest_bad_status",
                lambda: _qa_write_synthetic_pair(
                    self.bronze_root,
                    "qa-secret-match-1",
                    manifest_overrides={"status": "failed"},
                ),
                "manifest: manifest_invalid",
            ),
            (
                "manifest_bad_verification",
                lambda: _qa_write_synthetic_pair(
                    self.bronze_root,
                    "qa-secret-match-1",
                    manifest_overrides={"telemetry_verification": "file_name"},
                ),
                "manifest: manifest_invalid",
            ),
            (
                "manifest_go_zero_fetched_at",
                lambda: _qa_write_synthetic_pair(
                    self.bronze_root,
                    "qa-secret-match-1",
                    manifest_overrides={"fetched_at": "0001-01-01T00:00:00Z"},
                ),
                "manifest: manifest_invalid",
            ),
            (
                "unexpected_shard_kakao",
                lambda: _qa_write_synthetic_pair(
                    self.bronze_root, "qa-secret-match-3", shard="kakao"
                ),
                "manifest: unexpected_shard",
            ),
            (
                "unsafe_match_filename",
                lambda: self._bronze_path("manifests", "qa secret bad").write_bytes(b"{}"),
                "manifest: unsafe_name",
            ),
        )
        for label, mutate, expected in cases:
            with self.subTest(case=label):
                self.setUp()
                mutate()
                self._assert_stops_at_bronze(expected)

    def test_ac1_symlinks_inside_bronze_are_refused(self):
        target = self.root / "outside.json"
        target.write_bytes(b"{}")

        # Symlink replacing telemetry file -> telemetry: telemetry_not_regular.
        tpath = self._bronze_path("telemetry")
        tpath.unlink()
        tpath.symlink_to(target)
        self._assert_stops_at_bronze("telemetry: telemetry_not_regular")

        # Symlink replacing shard directory under manifests -> manifest: unsafe_name.
        self.setUp()
        mdir = self.bronze_root / "bronze" / "manifests" / "steam"
        real_copy = self.root / "real_manifests"
        real_copy.mkdir()
        for item in mdir.iterdir():
            (real_copy / item.name).write_bytes(item.read_bytes())
        for item in mdir.iterdir():
            item.unlink()
        mdir.rmdir()
        mdir.symlink_to(real_copy)
        spark, conn = mock.MagicMock(), mock.MagicMock()
        with self.assertRaises(RealDataError) as ctx:
            real016.validate(spark, conn, self.bronze_root, self.work_root)
        self.assertEqual(ctx.exception.stage, "bronze")
        self.assertIn("manifest: unsafe_name", ctx.exception.counts)
        self.assertEqual((spark.mock_calls, conn.mock_calls), ([], []))
        self.assertFalse(self.work_root.exists())

    def test_ac1_cr016_01_asset_url_and_document_schema_checks(self):
        """CR-016-01: whitespace in hostname & Go url.Parse rejections stop at Bronze."""
        known = [{"_T": "LogMatchStart", "_D": "2026-12-01T00:00:00Z"}]

        no_assets_doc = {
            "data": {"type": "match", "id": "qa-secret-match-1", "attributes": {"shardId": "steam"}},
            "included": [],
        }
        blank_asset_id_doc = {
            "data": {
                "type": "match",
                "id": "qa-secret-match-1",
                "attributes": {"shardId": "steam"},
                "relationships": {"assets": {"data": [{"type": "asset", "id": "   "}]}},
            },
            "included": [],
        }
        ambiguous_doc = {
            "data": {
                "type": "match",
                "id": "qa-secret-match-1",
                "attributes": {"shardId": "steam"},
                "relationships": {"assets": {"data": [{"type": "asset", "id": "qa-asset-1"}]}},
            },
            "included": [
                {"type": "asset", "id": "qa-asset-1", "attributes": {"URL": "https://cdn.example/1"}},
                {"type": "asset", "id": "qa-asset-1", "attributes": {"URL": "https://cdn.example/2"}},
            ],
        }

        stop_cases = (
            ("cr016_01_space_in_host", dict(url="https://telemetry example/x"), "match: asset_url_invalid"),
            ("non_https_scheme", dict(url="http://telemetry.example/x"), "match: asset_url_invalid"),
            ("non_numeric_port", dict(url="https://telemetry.example:abc/x"), "match: asset_url_invalid"),
            ("out_of_range_port", dict(url="https://telemetry.example:99999/x"), "match: asset_url_invalid"),
            ("userinfo_present", dict(url="https://user@telemetry.example/x"), "match: asset_url_invalid"),
            ("empty_host", dict(url="https:///x"), "match: asset_url_invalid"),
            ("tab_in_host", dict(url="https://telemetry\texample/x"), "match: asset_url_invalid"),
            ("percent20_in_host", dict(url="https://telemetry%20example/x"), "match: asset_url_invalid"),
            ("match_id_mismatch", dict(doc_id="qa-secret-wrong"), "match: match_id_mismatch"),
            ("shard_mismatch", dict(shard_id="kakao"), "match: shard_mismatch"),
            ("asset_missing", dict(match_doc=no_assets_doc), "match: asset_missing"),
            ("asset_blank_id", dict(match_doc=blank_asset_id_doc), "match: invalid_schema"),
            ("asset_ambiguous", dict(match_doc=ambiguous_doc), "match: asset_ambiguous"),
            ("telemetry_empty", dict(telemetry=[]), "telemetry: telemetry_empty"),
            ("telemetry_not_list", dict(telemetry={"k": 1}), "telemetry: invalid_schema"),
            (
                "telemetry_no_known_event",
                dict(telemetry=[{"_T": "LogUnknownEventOnly", "_D": "2026-12-01T00:00:00Z"}]),
                "telemetry: telemetry_no_known_event",
            ),
        )
        for label, kwargs, expected in stop_cases:
            with self.subTest(case=label):
                self.setUp()
                opts = {"telemetry": known, **kwargs}
                _qa_write_synthetic_pair(self.bronze_root, "qa-secret-match-1", **opts)
                self._assert_stops_at_bronze(expected)

        # Counterexample: unknown event alongside one known event is valid per contract.
        self.setUp()
        mixed = [
            {"_T": "LogUnknownCustom", "_D": "2026-12-01T00:00:00Z"},
            {"_T": "LogMatchStart", "_D": "2026-12-01T00:00:01Z"},
        ]
        _qa_write_synthetic_pair(self.bronze_root, "qa-secret-match-1", telemetry=mixed)
        counts = real016.read_bronze(self.bronze_root)
        self.assertEqual(counts[("steam", "qa-secret-match-1")], 2)

        # Targeted URL syntax matrix (matching Go url.Parse + isPlainHTTPS).
        for url, expected in (
            ("https://telemetry.example/file.json?sig=a%2Fb&raw=%zz", True),
            ("https://telemetry.example:443/x", True),
            ("https://[::1]:443/x", True),
            ("https://telemetry_cdn-1.example/path with space", True),
            ("https://telemetry example/x", False),
            ("https://telemetry\\example/x", False),
            ("https://telemetry%20example/x", False),
            ("https://telemetry.\nexample/x", False),
            (" https://telemetry.example/x", False),
            ("https://telemetry.example/%zz", False),
            ("https://telemetry.example/x#%zz", False),
            ("https://:pass@telemetry.example/x", False),
            ("https://:443/x", False),
        ):
            with self.subTest(url=url):
                self.assertIs(real016._is_plain_https(url), expected)

    def test_ac2_ac4_chronological_sample_redaction_and_evidence_line_boundaries(self):
        # Chronological ordering counterexample: fractional seconds sort after Z.
        t0 = "2026-12-01T00:00:00Z"
        t1 = "2026-12-01T00:00:00.05Z"
        t2 = "2026-12-01T00:00:00.5Z"
        sample = real016._sample(
            [
                {"created_at": t2, "map": "MapA", "mode": "squad-fpp", "roster_valid": True},
                {"created_at": None, "map": None, "mode": None, "roster_valid": False},
                {"created_at": t0, "map": "MapA", "mode": "squad-fpp", "roster_valid": True},
                {"created_at": t1, "map": "MapB", "mode": "solo-fpp", "roster_valid": True},
            ]
        )
        self.assertEqual(sample["first_created_at"], t0)
        self.assertEqual(sample["last_created_at"], t2)
        self.assertEqual(sample["roster_invalid_matches"], 1)
        self.assertEqual(sample["maps"], {"MapA": 2, "MapB": 1, UNKNOWN: 1})

        # Missing timestamps -> None (not empty string).
        missing_sample = real016._sample(
            [{"created_at": None, "map": None, "mode": None, "roster_valid": False}]
        )
        self.assertIsNone(missing_sample["first_created_at"])
        self.assertIsNone(missing_sample["last_created_at"])

        # Redaction: _stage suppresses cause and strips secret paths/URLs/DSNs.
        with self.assertRaises(RealDataError) as ctx, real016._stage("serving"):
            raise RuntimeError("postgresql://u:SUPERSECRET@127.0.0.1/db /real/qa-secret-match-1")
        self.assertEqual(str(ctx.exception), "serving failed: RuntimeError=1")
        self.assertTrue(ctx.exception.__suppress_context__)

        # Database with another active snapshot is refused without publishing.
        with (
            mock.patch.object(real016, "install"),
            mock.patch.object(real016, "current", return_value={"snapshot_id": "other-snap"}),
            mock.patch.object(real016, "_publish") as pub,
            self.assertRaises(RealDataError) as db_ctx,
        ):
            real016.publish_twice(None, self.root, "new-snap")
        self.assertEqual(db_ctx.exception.stage, "serving")
        pub.assert_not_called()

        # evidence_line boundary & negative validation.
        valid_report = {
            "matches": dict.fromkeys(real016.STAGES, 4),
            "events": 20,
            "rejected": 0,
            "gold_rows": 12,
            "kills": 0,
            "mismatches": 0,
        }
        self.assertEqual(
            real016.evidence_line(valid_report),
            "EVIDENCE REAL016 bronze=4 silver=4 gold=4 serving=4 dashboard=4 "
            "events=20 rejected=0 gold_rows=12 kills=0 mismatches=0",
        )
        for bad_override in (
            {"matches": dict.fromkeys(real016.STAGES, 0)},
            {"matches": {**valid_report["matches"], "dashboard": 3}},
            {"events": 0},
            {"events": True},
            {"gold_rows": 0},
            {"rejected": -1},
            {"kills": -1},
            {"kills": None},
            {"mismatches": 1},
        ):
            with self.subTest(bad=bad_override), self.assertRaises(ValueError):
                real016.evidence_line({**valid_report, **bad_override})


class Task016RealSnapshotAcceptanceTest(unittest.TestCase):
    """End-to-end offline acceptance QA on the mounted Steam snapshot (WWDM_REAL_ROOT)."""

    @classmethod
    def setUpClass(cls):
        raw_root = os.environ.get("WWDM_REAL_ROOT", "").strip()
        if not raw_root:
            raise AssertionError("WWDM_REAL_ROOT environment variable is required for TASK-016 QA")
        cls.real_root = Path(raw_root)
        if not cls.real_root.is_dir():
            raise AssertionError("WWDM_REAL_ROOT does not point to an existing directory")

        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.work = Path(temporary.name).resolve()

        # 1. Record read-only Bronze fingerprint & compute independent QA oracle directly from Bronze.
        cls.fingerprint_before = _qa_bronze_fingerprint(cls.real_root)
        cls.qa_matches = _qa_scan_real_bronze(cls.real_root)
        cls.qa_match_keys = set(cls.qa_matches.keys())
        cls.qa_n = len(cls.qa_matches)
        cls.qa_events = sum(m["events"] for m in cls.qa_matches.values())
        cls.qa_rejected = sum(m["rejected"] for m in cls.qa_matches.values())
        valid_kills = [m["kills"] for m in cls.qa_matches.values() if m["kills"] is not None]
        cls.qa_kills = sum(valid_kills) if valid_kills else None
        cls.qa_roster_invalid = sum(not m["roster_valid"] for m in cls.qa_matches.values())
        cls.qa_maps = dict(sorted(Counter(m["map"] for m in cls.qa_matches.values()).items()))
        cls.qa_modes = dict(sorted(Counter(m["mode"] for m in cls.qa_matches.values()).items()))
        ordered_created = sorted(
            (m["created_order"], m["created_at"])
            for m in cls.qa_matches.values()
            if m["created_at"] is not None
        )
        cls.qa_first_created = ordered_created[0][1] if ordered_created else None
        cls.qa_last_created = ordered_created[-1][1] if ordered_created else None

        # 2. Disposable PostgreSQL DB + single Spark local[2] session (progress & eventLog disabled).
        db_ctx = real016.temporary_database()
        cls.conn = db_ctx.__enter__()
        cls.addClassCleanup(db_ctx.__exit__, None, None, None)

        spark = (
            SparkSession.builder.master("local[2]")
            .appName("wwdm-qa-task016")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.eventLog.enabled", "false")
            .getOrCreate()
        )
        cls.addClassCleanup(spark.stop)
        spark.sparkContext.setLogLevel("ERROR")
        cls.spark_event_log_enabled = spark.sparkContext.getConf().get("spark.eventLog.enabled")

        # 3. Execute real016.validate once on the mounted real snapshot.
        cls.work_run = cls.work / "run1"
        cls.report = real016.validate(spark, cls.conn, cls.real_root, cls.work_run)

        # 4. Independently read materialized Silver JSONL & Gold Parquet (reusing single Spark session).
        cls.silver_dir = _qa_single_subdir(cls.work_run / "silver")
        cls.gold_dir = _qa_single_subdir(cls.work_run / "gold")
        cls.silver_manifest = json.loads((cls.silver_dir / "manifest.json").read_text("utf-8"))
        cls.snapshot_id = cls.silver_manifest["snapshot_id"]

        cls.silver_match_keys = set()
        with open(cls.silver_dir / "silver" / "matches.jsonl", encoding="utf-8") as fh:
            for line in fh:
                row = json.loads(line)
                cls.silver_match_keys.add((row["shard"], row["match_id"]))

        cls.silver_events_count = 0
        with open(cls.silver_dir / "silver" / "events.jsonl", encoding="utf-8") as fh:
            for _ in fh:
                cls.silver_events_count += 1

        cls.silver_rejects_count = 0
        cls.silver_reject_reasons = Counter()
        with open(cls.silver_dir / "silver" / "rejects.jsonl", encoding="utf-8") as fh:
            for line in fh:
                row = json.loads(line)
                cls.silver_rejects_count += 1
                cls.silver_reject_reasons[f"{row['stage']}: {row['reason']}"] += 1

        cls.gold_table_counts = {
            table: read_batch_table(spark, cls.gold_dir, table).count()
            for table in GOLD_SCHEMAS
        }
        cls.gold_rows_total = sum(cls.gold_table_counts.values())

        contrib_df = read_batch_table(spark, cls.gold_dir, "contributions")
        needed_metrics = (
            "matches",
            "team_kills",
            "weapon_kills",
            "combat_hits",
            "combat_kills",
            "damage_histogram",
        )
        cls.gold_contrib_rows = [
            row.asDict()
            for row in contrib_df.where(contrib_df["metric"].isin(*needed_metrics)).collect()
        ]
        cls.gold_match_keys = {
            (r["shard"], r["match_id"]) for r in cls.gold_contrib_rows if r["metric"] == "matches"
        }

        # Release Spark immediately after Gold materialization reads finish.
        spark.stop()

        # 5. Read Serving views & Dashboard data layer directly from PostgreSQL.
        cls.serving_rows_after_validate = _qa_serving_table_rows(cls.conn)
        cls.canonical_before_reload = canonical_state(cls.conn)
        cls.current_before_reload = dict(current(cls.conn))
        cls.serving_match_keys = {
            (row[0], row[1])
            for row in cls.conn.execute(
                "SELECT c.shard, c.match_id FROM serving.coverage c "
                "JOIN serving.active_snapshot a USING (load_id)"
            )
        }
        cls.history_combat_rows = [
            {
                "source_type": row[0],
                "map": row[1],
                "mode": row[2],
                "match_count": row[3],
                "eligible_count": row[4],
                "missing_count": row[5],
                "kills": row[6],
                "hits": row[7],
            }
            for row in cls.conn.execute(
                "SELECT source_type, map, mode, match_count, eligible_count, "
                "missing_count, kills, hits FROM serving.history_combat WHERE phase = '*'"
            )
        ]
        cls.view = read_snapshot(cls.conn)
        cls.dashboard_match_keys = {(r["shard"], r["match_id"]) for r in cls.view.matches}

        # 6. Explicit second publish of the same Gold batch into the same DB (idempotency check).
        cls.reload_result = publish_snapshot(
            cls.conn,
            load_batch(cls.gold_dir),
            expected_generation=cls.current_before_reload["generation"],
        )
        cls.serving_rows_after_reload = _qa_serving_table_rows(cls.conn)
        cls.canonical_after_reload = canonical_state(cls.conn)
        cls.current_after_reload = dict(current(cls.conn))
        cls.view_after_reload = read_snapshot(cls.conn)

        # 7. Confirm Bronze remained strictly read-only.
        cls.fingerprint_after = _qa_bronze_fingerprint(cls.real_root)

    def _assert_same_match_keys(self, actual, expected, label):
        """Compare match-key sets without leaking real match IDs on failure."""
        missing = len(expected - actual)
        extra = len(actual - expected)
        self.assertEqual(
            (len(actual), missing, extra),
            (len(expected), 0, 0),
            f"{label} match set mismatch: actual={len(actual)}, missing={missing}, extra={extra}",
        )

    def _qa_expected_for_filter(self, flt):
        selected = [
            m
            for m in self.qa_matches.values()
            if (flt.source is None or flt.source == real016.SHARD)
            and (flt.map is None or m["map"] == flt.map)
            and (flt.mode is None or m["mode"] == flt.mode)
        ]
        eligible = [m for m in selected if m["roster_valid"]]
        kills = sum(m["kills"] for m in eligible) if eligible else None
        return len(selected), len(eligible), kills

    def _gold_for_filter(self, flt):
        rows = [
            r
            for r in self.gold_contrib_rows
            if (flt.source is None or r["source_type"] == flt.source)
            and (flt.map is None or r["map"] == flt.map)
            and (flt.mode is None or r["mode"] == flt.mode)
        ]
        match_keys = {(r["shard"], r["match_id"]) for r in rows if r["metric"] == "matches"}
        eligible_keys = {
            (r["shard"], r["match_id"])
            for r in rows
            if r["metric"] == "matches" and r["roster_valid"]
        }
        team_kills = sum(r["n"] for r in rows if r["metric"] == "team_kills")
        weapon_kills = sum(r["n"] for r in rows if r["metric"] == "weapon_kills")
        self.assertEqual(team_kills, weapon_kills)
        return len(match_keys), len(eligible_keys), (weapon_kills if eligible_keys else None)

    def _serving_for_filter(self, flt):
        rows = [
            r
            for r in self.history_combat_rows
            if (flt.source is None or r["source_type"] == flt.source)
            and (flt.map is None or r["map"] == flt.map)
            and (flt.mode is None or r["mode"] == flt.mode)
        ]
        for r in rows:
            self.assertEqual(r["missing_count"], r["match_count"] - r["eligible_count"])
            if r["eligible_count"] == 0:
                self.assertIsNone(r["kills"], "roster-invalid group must have NULL kills, not 0")
            else:
                self.assertIsNotNone(r["kills"])
        match_count = sum(r["match_count"] for r in rows)
        eligible_count = sum(r["eligible_count"] for r in rows)
        known_kills = [r["kills"] for r in rows if r["kills"] is not None]
        kills = sum(known_kills) if eligible_count > 0 else None
        return match_count, eligible_count, kills

    def test_01_ac1_bronze_integrity_and_readonly(self):
        self.assertEqual(self.spark_event_log_enabled, "false")
        self.assertGreater(self.qa_n, 0)
        self.assertEqual(self.report["matches"]["bronze"], self.qa_n)
        self.assertEqual(
            self.fingerprint_before,
            self.fingerprint_after,
            "WWDM_REAL_ROOT Bronze tree must not be modified during QA",
        )

    def test_02_ac2_silver_gold_reconciliation_and_explanations(self):
        # Match sets across Bronze, Silver, Gold.
        self._assert_same_match_keys(self.silver_match_keys, self.qa_match_keys, "silver")
        self._assert_same_match_keys(self.gold_match_keys, self.qa_match_keys, "gold")
        self.assertEqual(self.report["matches"]["silver"], self.qa_n)
        self.assertEqual(self.report["matches"]["gold"], self.qa_n)

        # Event accounting: input = accepted + rejected.
        self.assertGreater(self.qa_events, 0)
        self.assertGreaterEqual(self.qa_rejected, 0)
        self.assertEqual(self.silver_events_count + self.silver_rejects_count, self.qa_events)
        self.assertEqual(self.silver_rejects_count, self.qa_rejected)
        self.assertEqual(self.report["events"], self.qa_events)
        self.assertEqual(self.report["accepted_events"], self.silver_events_count)
        self.assertEqual(self.report["rejected"], self.qa_rejected)
        self.assertEqual(self.report["rejected_by_reason"], dict(sorted(self.silver_reject_reasons.items())))
        self.assertEqual(sum(self.report["rejected_by_reason"].values()), self.qa_rejected)

        # Gold table row counts and kill/hit status accounting.
        self.assertGreater(self.gold_rows_total, 0)
        self.assertEqual(self.report["gold_tables"], self.gold_table_counts)
        self.assertEqual(self.report["gold_rows"], self.gold_rows_total)
        self.assertEqual(self.report["silver_rows"]["events"], self.silver_events_count)
        self.assertEqual(self.report["silver_rows"]["rejects"], self.silver_rejects_count)
        self.assertEqual(
            sum(self.report["damage_events"].values()),
            self.report["silver_rows"]["damage_events"],
        )
        self.assertEqual(
            sum(self.report["kill_events"].values()),
            self.report["silver_rows"]["kill_events"],
        )
        self.assertEqual(self.report["damage_events"]["eligible"], self.report["hits"] or 0)
        self.assertEqual(self.report["kill_events"]["eligible"], self.report["kills"] or 0)
        self.assertEqual(self.report["damage_rules"]["accepted"], self.report["hits"] or 0)
        self.assertEqual(
            sum(self.report["damage_rules"].values())
            - self.report["damage_rules"].get("event_rejected", 0),
            self.report["silver_rows"]["damage_events"],
        )

        # Independent QA kills vs Gold & report.
        self.assertIsInstance(self.qa_kills, int)
        self.assertGreaterEqual(self.qa_kills, 0)
        self.assertEqual(self.report["kills"], self.qa_kills)
        combat_eligible_kills = sum(
            r["n"]
            for r in self.gold_contrib_rows
            if r["metric"] == "combat_kills" and r["dimension"] == "eligible"
        )
        self.assertEqual(combat_eligible_kills, self.qa_kills)

        # Sample scope matches independent Bronze metadata.
        self.assertEqual(
            self.report["sample"],
            {
                "shard": real016.SHARD,
                "maps": self.qa_maps,
                "modes": self.qa_modes,
                "first_created_at": self.qa_first_created,
                "last_created_at": self.qa_last_created,
                "roster_invalid_matches": self.qa_roster_invalid,
            },
        )

    def test_03_ac3_serving_dashboard_filters_and_idempotency(self):
        # Match sets across Serving and Dashboard.
        self._assert_same_match_keys(self.serving_match_keys, self.qa_match_keys, "serving")
        self._assert_same_match_keys(self.dashboard_match_keys, self.qa_match_keys, "dashboard")
        self.assertEqual(self.report["matches"]["serving"], self.qa_n)
        self.assertEqual(self.report["matches"]["dashboard"], self.qa_n)
        self.assertEqual(self.serving_rows_after_validate["snapshots"], 1)
        self.assertEqual(self.serving_rows_after_validate["coverage"], self.qa_n)

        # Dashboard filter options cover observed sample maps & modes.
        opts = options(self.view)
        self.assertEqual(opts["source"], [real016.SHARD])
        self.assertEqual(opts["map"], sorted(self.qa_maps))
        self.assertEqual(opts["mode"], sorted(self.qa_modes))

        # Reconcile match counts and total kills across QA oracle, Gold, Serving, and Dashboard.
        first_match = next(iter(self.qa_matches.values()))
        filter_cases = [
            ("all", Filters()),
            ("source_steam", Filters(source=real016.SHARD)),
            *[(f"map_{i}", Filters(map=name)) for i, name in enumerate(self.qa_maps)],
            *[(f"mode_{i}", Filters(mode=name)) for i, name in enumerate(self.qa_modes)],
            (
                "combined_map_mode",
                Filters(map=first_match["map"], mode=first_match["mode"]),
            ),
            ("absent_map_counterexample", Filters(map="__qa_absent_map__")),
        ]
        for label, flt in filter_cases:
            with self.subTest(filter_case=label):
                qa_n, qa_elig, qa_kills = self._qa_expected_for_filter(flt)
                gold_n, gold_elig, gold_kills = self._gold_for_filter(flt)
                srv_n, srv_elig, srv_kills = self._serving_for_filter(flt)
                ov = overview(self.view, flt)
                hi = history(self.view, flt)
                wk = hi.charts["weapon_kills"]
                dash_kills = (wk.n or 0) + (wk.unknown or 0)

                self.assertEqual((gold_n, srv_n, ov.match_count, hi.match_count), (qa_n,) * 4)
                self.assertEqual((gold_elig, srv_elig), (qa_elig, qa_elig))
                self.assertEqual((gold_kills, srv_kills), (qa_kills, qa_kills))
                self.assertEqual(dash_kills, qa_kills or 0)

                if qa_n == 0:
                    self.assertEqual(wk.state, "empty")
                    self.assertIsNone(figure(wk))
                elif wk.state == "ok":
                    self.assertIsNotNone(figure(wk))

        # Idempotency: republishing the same snapshot adds zero rows and changes no totals.
        self.assertTrue(self.reload_result.reused)
        self.assertEqual(self.serving_rows_after_reload, self.serving_rows_after_validate)
        self.assertEqual(self.canonical_after_reload, self.canonical_before_reload)
        self.assertEqual(
            self.current_after_reload["generation"],
            self.current_before_reload["generation"],
        )
        self.assertEqual(self.serving_rows_after_reload["snapshots"], 1)
        self.assertEqual(
            overview(self.view_after_reload, Filters()).match_count,
            overview(self.view, Filters()).match_count,
        )
        self.assertEqual(
            history(self.view_after_reload, Filters()).charts["weapon_kills"].n,
            history(self.view, Filters()).charts["weapon_kills"].n,
        )
        self.assertEqual(
            history(self.view_after_reload, Filters()).charts["weapon_kills"].unknown,
            history(self.view, Filters()).charts["weapon_kills"].unknown,
        )

    def test_04_ac4_report_redaction_limits_and_emit_evidence(self):
        # Required scope limits disclosed.
        limits_text = " ".join(self.report["limits"])
        self.assertIn("asset_link", limits_text)
        self.assertIn("PUBG", limits_text)
        self.assertEqual(self.report["mismatches"], 0)

        # Build & validate the exact REAL016 evidence line against independent QA totals.
        line = real016.evidence_line(self.report)
        match = _QA_EVIDENCE_RE.fullmatch(line)
        self.assertIsNotNone(match, f"unexpected REAL016 format: {line}")
        nums = tuple(int(g) for g in match.groups())
        self.assertEqual(
            nums,
            (
                self.qa_n,
                self.qa_n,
                self.qa_n,
                self.qa_n,
                self.qa_n,
                self.qa_events,
                self.qa_rejected,
                self.gold_rows_total,
                self.qa_kills,
            ),
        )
        self.assertGreater(self.qa_n, 0)
        self.assertGreater(self.qa_events, 0)
        self.assertGreater(self.gold_rows_total, 0)
        self.assertGreaterEqual(self.qa_rejected, 0)
        self.assertGreaterEqual(self.qa_kills, 0)

        # Redaction check: no real match IDs, accounts, source/work paths, URLs, or PG secrets.
        serialized = json.dumps(self.report, ensure_ascii=False) + "\n" + line
        dsn_parts = conninfo.conninfo_to_dict(os.environ["WWDM_PG_DSN"])
        forbidden_tokens = [
            "http://",
            "https://",
            "account.",
            str(self.real_root),
            str(self.real_root.resolve()),
            str(self.work),
            os.environ["WWDM_PG_DSN"],
        ]
        if dsn_parts.get("password"):
            forbidden_tokens.append(dsn_parts["password"])
        for token in forbidden_tokens:
            if token:
                self.assertNotIn(token, serialized, "sensitive token leaked into report/evidence")
        for _, match_id in self.qa_match_keys:
            self.assertNotIn(match_id, serialized, "real match_id leaked into report/evidence")

        # Confirm all five layers agree before emitting the single accepted evidence line.
        self._assert_same_match_keys(self.silver_match_keys, self.qa_match_keys, "silver")
        self._assert_same_match_keys(self.gold_match_keys, self.qa_match_keys, "gold")
        self._assert_same_match_keys(self.serving_match_keys, self.qa_match_keys, "serving")
        self._assert_same_match_keys(self.dashboard_match_keys, self.qa_match_keys, "dashboard")
        self.assertEqual(self.fingerprint_before, self.fingerprint_after)

        print("\n" + line, flush=True)


if __name__ == "__main__":
    unittest.main()
