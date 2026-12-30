"""Reconcile one Steam Bronze snapshot from its files to the dashboard (TASK-016).

    with temporary_database() as conn:
        report = validate(spark, conn, data_root, work_root)
    print(evidence_line(report), flush=True)

validate(spark, conn, data_root, work_root) -> report
    data_root holds bronze/{manifests,matches,telemetry}/steam and is only read.
    work_root gets Silver and Gold, outside Git and outside Bronze. conn is an
    autocommit connection of the owner of a disposable database. Every pair must be
    good: nothing is skipped. The steps are bronze, silver, gold, serving, dashboard.
    The first one that fails raises RealDataError and the later ones do not run, so
    PostgreSQL is not touched, not even its schema, before Gold agrees with Bronze.
    A second call with the same Bronze and conn changes no row, also with another
    work_root.

read_bronze(data_root) -> {(shard, match_id): raw events}
    The first step alone, without services. A pair needs a complete manifest, both
    checksums, the match ID and shard of its path, the asset reference that the
    collector used (relationships.assets joined with included, one HTTPS URL), and
    telemetry with at least one known event. A match or telemetry file without a
    manifest is an error too.

RealDataError has stage and counts {code: n}. Neither it nor the report has match
IDs, players, paths or URLs. The keys of read_bronze are match IDs: never print them.

The report:
    matches            distinct matches of bronze, silver, gold, serving, dashboard
    events             elements of the raw arrays = accepted_events + rejected
    rejected           elements that are in Silver rejects, see rejected_by_reason
    damage_rules       raw damage elements by the rule that made them no hit, and
                       "accepted" for hits
    damage_events, kill_events
                       Silver rows by status in Gold: eligible, excluded, missing
    silver_rows, gold_tables, gold_rows
                       rows by table. gold_rows is the sum over all Gold tables
    hits, kills, damage
                       totals of matches with a valid roster. None if there is none
    serving_rows       rows by table, the same after publishing twice
    dashboard_filters  number of filters with equal pages: none, source, and every
                       map and mode of the sample
    sample, limits     scope of the snapshot, and what the numbers do not show
    mismatches         0, because any difference raises
"""

import os
import re
import stat
import uuid
from collections import Counter
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.parse import urlsplit

from psycopg import conninfo, sql

from apps.dashboard import Filters, history, overview, read_snapshot
from benchmarks import reconcile
from benchmarks.repeat import BenchmarkError
from pipelines.normalize import (
    PairError,
    SnapshotError,
    load_pair,
    normalize_snapshot,
    read_table,
)
from pipelines.normalize.bronze import list_keys
from pipelines.normalize.contract import KNOWN_EVENTS, UNKNOWN
from pipelines.normalize.values import mapping, parse_instant, parse_json, text
from pipelines.spark import GOLD_SCHEMAS, BatchError, read_batch_table, run_batch
from services.serving import (
    ServingError,
    canonical_state,
    connect,
    current,
    fetch,
    install,
    load_batch,
    publish_snapshot,
)

SHARD = "steam"
STAGES = ("bronze", "silver", "gold", "serving", "dashboard")
STATUSES = ("eligible", "excluded", "missing")
LIMITS = (
    "Chỉ mô tả các trận trong snapshot, không suy rộng cho toàn bộ dữ liệu PUBG.",
    "Telemetry gắn với trận qua asset_link, chưa đối chiếu ID bên trong telemetry.",
    "Không đo collector, Kafka, tournament hay episode.",
)
_SILVER = ("matches", "participants", "events", "kill_events", "rejects")
_METRICS = ("matches", "team_damage", "team_kills", "combat_hits", "combat_kills",
            "damage_histogram", "damage_by_distance", "weapon_kills")
# Their messages have codes and counts only. Of other errors only the type is shown.
_SAFE = (PairError, SnapshotError, BatchError, ServingError)
# What url.Parse in Go takes: host[:port] may escape only non-ASCII bytes and "%".
_CONTROL = re.compile(r"[\x00-\x1f\x7f]")
_HOST = re.compile(r"""(?:[A-Za-z0-9\-_.~!$&'()*+,;=:\[\]<>"]|[^\x00-\x7f]"""
                   r"""|%25|%[89A-Fa-f][0-9A-Fa-f])+""")
_BAD_ESCAPE = re.compile(r"%(?![0-9A-Fa-f]{2})")


class RealDataError(BenchmarkError):
    """A stage failed. Holds codes and counts, never IDs, paths or payload."""

    def __init__(self, stage, counts):
        self.stage, self.counts = stage, dict(counts)
        super().__init__(stage + " failed: " + ", ".join(
            f"{code}={n}" for code, n in sorted(self.counts.items())))


@contextmanager
def _stage(name):
    """Name the stage of any error, without its cause, which could show IDs."""
    try:
        yield
    except RealDataError:
        raise
    except _SAFE as error:
        raise RealDataError(name, {f"{type(error).__name__}: {error}": 1}) from None
    except Exception as error:
        raise RealDataError(name, {type(error).__name__: 1}) from None


@contextmanager
def temporary_database(dsn=None):
    """Connection to a new empty database, which is dropped at the end."""
    dsn = dsn or os.environ["WWDM_PG_DSN"]
    name = "wwdm_real016_" + uuid.uuid4().hex
    with closing(connect(dsn)) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            with closing(connect(conninfo.make_conninfo(dsn, dbname=name))) as conn:
                yield conn
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(
                sql.Identifier(name)))


def validate(spark, conn, data_root, work_root):
    """Run every stage and return the report, see the module."""
    work = Path(work_root)
    with _stage("bronze"):
        inputs = read_bronze(data_root)
        layers = {"bronze": reconcile.bronze_facts(inputs)}

    with _stage("silver"):
        snapshot = normalize_snapshot(data_root, work / "silver", inputs)
        failures = {f"{row['stage']}: {row['reason']}": row["count"]
                    for row in snapshot.report["failures"]}
        if failures:
            raise RealDataError("silver", failures)
        layers["silver"] = reconcile.silver_facts(
            *(read_table(snapshot.path, table) for table in _SILVER))
        _require_equal("silver", layers)
        rejected = Counter(f"{row['stage']}: {row['reason']}"
                           for row in read_table(snapshot.path, "rejects"))
        sample = _sample(list(read_table(snapshot.path, "matches")))

    with _stage("gold"):
        batch = run_batch(spark, data_root, snapshot.path, work / "gold")
        rows = _collect(spark, batch.path, "contributions", "metric", _METRICS)
        quality = _collect(spark, batch.path, "quality", "feature", ("event",))
        layers["gold"] = reconcile.gold_facts(rows, quality)
        tables = {name: entry["rows"] for name, entry in batch.manifest["tables"].items()}
        totals = reconcile.totals(layers["gold"])
        combat = {table: _statuses(rows, metric) for table, metric in (
            ("damage_events", "combat_hits"), ("kill_events", "combat_kills"))}
        rules = _damage_rules(snapshot.report)
        _require_equal("gold", layers, _unexplained(
            totals, tables, rejected, combat, rules))

    with _stage("serving"):
        serving_rows = publish_twice(conn, batch.path, snapshot.snapshot_id)
        layers["serving"] = reconcile.gold_facts(
            fetch(conn, "unified"), fetch(conn, "overview_quality", feature="event"))
        _require_equal("serving", layers)

    with _stage("dashboard"):
        view = read_snapshot(conn)
        layers["dashboard"] = dashboard_facts(view)
        filters = _filters(sample)
        _require_equal("dashboard", layers, Counter(
            f"page.{name}" for name, chosen in filters.items()
            if expected_page(rows, quality, chosen) != shown_page(view, chosen)))

    gold_tables = {name: tables[name] for name in GOLD_SCHEMAS}
    return {
        "matches": {name: len(facts) for name, facts in layers.items()},
        "events": totals["input"], "accepted_events": totals["events"],
        "rejected": totals["rejected"],
        "rejected_by_reason": dict(sorted(rejected.items())),
        "damage_rules": rules, **combat,
        "silver_rows": {name: n for name, n in tables.items() if name not in gold_tables},
        "gold_tables": gold_tables, "gold_rows": sum(gold_tables.values()),
        "hits": totals["hits"], "kills": totals["kills"],
        "damage": None if totals["damage"] is None else str(totals["damage"]),
        "serving_rows": serving_rows, "dashboard_filters": len(filters),
        "sample": sample, "limits": list(LIMITS), "mismatches": 0}


def evidence_line(report):
    """The line REAL016 of tasks/TASK-016.md. ValueError if it cannot be claimed."""
    counts = report["matches"]
    if set(counts) != set(STAGES) or len(set(counts.values())) != 1 \
            or report["mismatches"] != 0:
        raise ValueError("the report has differences")
    if any(type(n) is not int or n < 1
           for n in (counts["bronze"], report["events"], report["gold_rows"])) \
            or any(type(n) is not int or n < 0
                   for n in (report["rejected"], report["kills"])):
        raise ValueError("the report lacks a count")
    return ("EVIDENCE REAL016 " + " ".join(f"{name}={counts[name]}" for name in STAGES)
            + f" events={report['events']} rejected={report['rejected']}"
            + f" gold_rows={report['gold_rows']} kills={report['kills']} mismatches=0")


# Bronze

def read_bronze(data_root):
    """Check every pair and count its raw events, one pair in memory at a time."""
    keys, unsafe = list_keys(data_root)
    problems, inputs = Counter(), {}
    if unsafe:
        problems["manifest: unsafe_name"] = unsafe
    if not keys:
        problems["manifest: no_pairs"] = 1
    for kind, stage in (("matches", "match"), ("telemetry", "telemetry")):
        extra = _names(data_root, kind) - {name for shard, name in keys if shard == SHARD}
        if extra:
            problems[stage + ": without_manifest"] = len(extra)
    for shard, match_id in keys:
        try:
            if shard != SHARD:
                raise PairError("manifest", "unexpected_shard")
            inputs[shard, match_id] = _check_pair(load_pair(data_root, shard, match_id))
        except PairError as error:
            problems[str(error)] += 1
    if problems:
        raise RealDataError("bronze", problems)
    return inputs


def _names(data_root, kind):
    """Names of the JSON files of a kind. load_pair refuses links on the way."""
    path = Path(data_root) / "bronze" / kind / SHARD
    if not os.path.lexists(path) or not stat.S_ISDIR(os.lstat(path).st_mode):
        return set()
    return {item.stem for item in path.iterdir() if item.suffix == ".json"}


def _check_pair(pair):
    """Number of raw events of a pair whose documents belong to its key."""
    document = _parse(pair.match_bytes, "match")
    data = mapping(mapping(document).get("data"))
    if data.get("type") != "match" or not isinstance(data.get("id"), str):
        raise PairError("match", "invalid_schema")
    if data["id"] != pair.match_id:
        raise PairError("match", "match_id_mismatch")
    if mapping(data.get("attributes")).get("shardId") not in (None, pair.shard):
        raise PairError("match", "shard_mismatch")
    _check_asset(data, document.get("included"))
    events = _parse(pair.telemetry_bytes, "telemetry")
    if not isinstance(events, list):
        raise PairError("telemetry", "invalid_schema")
    if not events:
        raise PairError("telemetry", "telemetry_empty")
    if not any(text(mapping(item).get("_T")) in KNOWN_EVENTS for item in events):
        raise PairError("telemetry", "telemetry_no_known_event")
    return len(events)


def _parse(raw, stage):
    try:
        return parse_json(raw)
    except ValueError:
        raise PairError(stage, "invalid_json") from None


def _check_asset(data, included):
    """The join of resolveTelemetryURL in internal/pubg/parse.go. Shows no URL."""
    refs = mapping(mapping(data.get("relationships")).get("assets")).get("data")
    if refs is None:
        raise PairError("match", "asset_missing")
    if not isinstance(refs, list) or not isinstance(included, (list, type(None))):
        raise PairError("match", "invalid_schema")
    refs = [mapping(ref) for ref in refs]
    if any(not isinstance(ref.get("type"), str) or text(ref.get("id")) is None
           for ref in refs):
        raise PairError("match", "invalid_schema")
    wanted = {ref["id"] for ref in refs if ref["type"] == "asset"}
    urls = {}
    for item in map(mapping, included or ()):
        url = text(mapping(item.get("attributes")).get("URL"))
        if item.get("type") == "asset" and text(item.get("id")) in wanted and url:
            urls.setdefault(item["id"], set()).add(url)
    if not wanted or urls.keys() != wanted:
        raise PairError("match", "asset_missing")
    found = set().union(*urls.values())
    if len(found) != 1:
        raise PairError("match", "asset_ambiguous")
    if not _is_plain_https(found.pop()):
        raise PairError("match", "asset_url_invalid")


def _is_plain_https(url):
    """isPlainHTTPS in internal/pubg/client.go, with the syntax errors of url.Parse.

    urlsplit removes leading spaces, tabs and line breaks, and takes any host.
    """
    if url.startswith(" ") or _CONTROL.search(url):
        return False
    try:
        parts = urlsplit(url)
        parts.port  # urlsplit checks the port only here
    except ValueError:
        return False
    return bool(parts.scheme == "https" and parts.hostname and parts.username is None
                and _HOST.fullmatch(parts.netloc)
                and not _BAD_ESCAPE.search(parts.path + "#" + parts.fragment))


# Silver and Gold

def _require_equal(stage, layers, more=()):
    """Raise the number of differences by layer and field, without the matches."""
    counts = Counter(more)
    if len(layers) > 1:
        counts.update(f"{layer}.{name}" for layer, _, name, _, _
                      in reconcile.reconcile(layers)["differences"])
    if counts:
        raise RealDataError(stage, counts)


def _sample(matches):
    created = sorted((row["created_at"] for row in matches if row["created_at"]),
                     key=lambda value: parse_instant(value).order)
    return {
        "shard": SHARD,
        "maps": dict(sorted(Counter(row["map"] or UNKNOWN for row in matches).items())),
        "modes": dict(sorted(Counter(row["mode"] or UNKNOWN for row in matches).items())),
        "first_created_at": created[0] if created else None,
        "last_created_at": created[-1] if created else None,
        "roster_invalid_matches": sum(not row["roster_valid"] for row in matches)}


def _collect(spark, batch_path, table, column, values):
    frame = read_batch_table(spark, batch_path, table)
    return frame.where(frame[column].isin(*values)).collect()


def _statuses(rows, metric):
    found = Counter()
    for row in rows:
        if row["metric"] == metric:
            found[row["dimension"]] += row["n"]
    return {**dict.fromkeys(STATUSES, 0), **found}


def _damage_rules(report):
    """Raw damage elements by the rule of Silver that decided about them."""
    found = Counter(accepted=0)
    for group in report["groups"]:
        for row in group["coverage"]:
            if row["feature"] == "combat":
                found["accepted"] += row["accepted_count"]
                found.update(row["reasons"])
    return dict(sorted(found.items()))


def _unexplained(totals, tables, rejected, combat, rules):
    """Names of the row counts that the contract does not explain.

    Rejected elements have no event row. Every damage or kill event is one row of its
    table with one status in Gold, and only eligible ones are hits or credited kills.
    """
    checks = {
        "rejects.reasons": (sum(rejected.values()), totals["rejected"]),
        "rejects.rows": (tables["rejects"], totals["rejected"]),
        "events.rows": (tables["events"], totals["events"]),
        "damage_events.rows": (tables["damage_events"],
                               sum(combat["damage_events"].values())),
        "kill_events.rows": (tables["kill_events"], sum(combat["kill_events"].values())),
        "damage_events.eligible": (combat["damage_events"]["eligible"],
                                   totals["hits"] or 0),
        "kill_events.eligible": (combat["kill_events"]["eligible"], totals["kills"] or 0),
        "damage_rules.accepted": (rules["accepted"], totals["hits"] or 0),
        "damage_rules.rows": (sum(rules.values()) - rules.get("event_rejected", 0),
                              tables["damage_events"])}
    return [name for name, (left, right) in checks.items() if left != right]


# Serving

def publish_twice(conn, batch_path, snapshot_id):
    """Publish a batch, publish it again, and return {table: rows} of serving.

    Refuses a database whose active snapshot is another one, because only a
    disposable database may be written.
    """
    install(conn)
    if current(conn)["snapshot_id"] not in (None, snapshot_id):
        raise RealDataError("serving", {"database_has_another_snapshot": 1})
    _publish(conn, batch_path)
    before = _table_rows(conn), canonical_state(conn)
    again = _publish(conn, batch_path)
    after = _table_rows(conn), canonical_state(conn)
    if not again.reused or after != before:
        raise RealDataError("serving", {"rerun_changed_serving": 1})
    return after[0]


def _publish(conn, batch_path):
    return publish_snapshot(conn, load_batch(batch_path),
                            expected_generation=current(conn)["generation"])


def _table_rows(conn):
    names = [name for name, in conn.execute(
        "SELECT table_name::text FROM information_schema.tables "
        "WHERE table_schema = 'serving' AND table_type = 'BASE TABLE' ORDER BY 1")]
    return {name: conn.execute(sql.SQL("SELECT count(*) FROM {}").format(
        sql.Identifier("serving", name))).fetchone()[0] for name in names}


# Dashboard

def dashboard_facts(view):
    """Facts of each match in what the dashboard reads, for reconcile.

    Hits and damage come from damage_histogram and kills from weapon_kills, not from
    the team metrics that the serving layer is compared with.
    """
    found = {}
    for row in view.matches:
        known = row["roster_valid"]
        found[row["shard"], row["match_id"]] = {
            "input": 0, "events": 0, "rejected": 0, "hits": 0 if known else None,
            "kills": 0 if known else None,
            "damage": reconcile.exact(0) if known else None}
    for row in view.contributions:
        facts = found[row["shard"], row["match_id"]]
        if row["metric"] == "damage_histogram":
            facts["hits"] += row["n"]
            facts["damage"] += reconcile.exact(row["value"])
        elif row["metric"] == "weapon_kills":
            facts["kills"] += row["n"]
    for row in view.quality:
        if row["feature"] == "event":
            facts = found[row["shard"], row["match_id"]]
            facts["input"] += row["input_count"]
            facts["events"] += row["accepted_count"]
            facts["rejected"] += row["rejected_count"]
    return found


def _filters(sample):
    """{name: Filters}. The names go into errors, so they have no map or mode."""
    return {
        "all": Filters(), "source": Filters(source=SHARD),
        **{f"map{i}": Filters(map=name) for i, name in enumerate(sample["maps"])},
        **{f"mode{i}": Filters(mode=name) for i, name in enumerate(sample["modes"])}}


def expected_page(contributions, quality, filters):
    """What shown_page must return, from Gold rows and the same filter."""
    wanted = {column: value for column, value in (
        ("source_type", filters.source), ("map", filters.map), ("mode", filters.mode))
        if value is not None}
    rows = [row for row in contributions
            if all(row[column] == value for column, value in wanted.items())]
    keys = {(row["shard"], row["match_id"]) for row in rows
            if row["metric"] == "matches"}

    def count(metric):
        return sum(row["n"] for row in rows if row["metric"] == metric)

    bins, damage = Counter(), {}
    for row in rows:
        if row["metric"] == "damage_by_distance" and row["dimension"] != UNKNOWN:
            bins[row["dimension"]] += row["n"]
            damage[row["dimension"]] = damage.get(row["dimension"], 0) + row["value"]
    return {
        "matches": (len(keys), len(keys)),
        "input": sum(row["input_count"] for row in quality
                     if (row["shard"], row["match_id"]) in keys),
        "hits": count("damage_histogram"), "kills": count("weapon_kills"),
        # The chart rounds the exact sum of a bin to a float once.
        "damage_by_distance": {
            label: (n, float(damage[label])) for label, n in bins.items()}}


def shown_page(view, filters):
    """Numbers of the tabs Data Overview and Historical Analytics."""
    first, second = overview(view, filters), history(view, filters)

    def count(key):
        chart = second.charts[key]
        return (chart.n or 0) + (chart.unknown or 0)

    return {
        "matches": (first.match_count, second.match_count),
        "input": first.stats["event_indices"].value if first.stats else 0,
        "hits": count("damage_histogram"), "kills": count("weapon_kills"),
        "damage_by_distance": {
            point["label"]: (point["denominator"], point["numerator"])
            for point in second.charts["damage_by_distance"].points}}
