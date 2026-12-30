"""Episodes of TASK-013 on Spark, their Gold and the comparison of cohorts.

run_episodes(spark, batch_path, output_root, *, partitions=2, config=RuleConfig(),
             codec="snappy") -> BatchResult
    Reads Silver of a published TASK-007 batch, which stays unchanged. Publishes
    output_root/{batch_id}/ with episodes/, gold/episode_statistics/ and
    manifest.json. partitions never changes the rows or the ID.
read_episode_table(spark, path, table)
    DataFrame of a table in pipelines.episodes.TABLES.
compare_reference(spark, path, run)
    {"equal", "counts_equal", "tables"} against an EpisodeRun of the reference.
compare_cohorts(spark, batch_path, episodes_path)
    Third-party rate by map, hits per minute by phase, damage by distance, hits by
    bot cohort, and tournament next to public. Every row has its N. The two sources
    are only compared if the tournament link and the game version are verified.

The rule itself is pipelines.episodes.detect_match, applied to whole matches. Gold
is computed in SQL and does not share code with the reference.
"""

import hashlib
import shutil
import tempfile
from collections import Counter
from functools import partial
from itertools import groupby
from pathlib import Path

from py4j.protocol import Py4JError
from pyspark import StorageLevel
from pyspark.errors import PySparkException
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from pipelines.episodes import KEYS, TABLES, RuleConfig, detect_match
from pipelines.episodes.contract import (
    DETECTOR_VERSION,
    EVENT_COLUMNS,
    MATCH_COLUMNS,
    MODES,
)
from pipelines.episodes.groups import ratio
from pipelines.episodes.rule import DAMAGE_EVENT
from pipelines.episodes.store import positive
from pipelines.normalize.values import dump_json
from pipelines.spark.batch import BatchResult, check_output
from pipelines.spark.contract import CODECS, UNKNOWN, BatchError
from pipelines.spark.lake import (
    describe_files,
    local_uri,
    logical_digests,
    open_session,
    publish,
    read_batch_table,
    row_line,
    verify_batch,
    versions,
    write_manifest,
    write_table,
)

EPISODE_BATCH_VERSION = "spark_episodes_v1"
_PATHS = {"episodes": "episodes", "episode_statistics": "gold/episode_statistics"}
_TYPES = {"string": StringType(), "time": StringType(), "int": IntegerType(),
          "long": LongType(), "double": DoubleType(),
          "longs": ArrayType(LongType(), containsNull=False)}
_COUNTS = """
    count(DISTINCT e.match_id) AS match_count, count(*) AS episode_count,
    count(IF(e.label = 'candidate', 1, NULL)) AS candidate_count,
    count(IF(e.label = 'negative', 1, NULL)) AS negative_count,
    count(IF(e.label = 'ambiguous', 1, NULL)) AS ambiguous_count"""


def _struct(table):
    return StructType([StructField(name, _TYPES[kind], nullable)
                       for name, kind, nullable in TABLES[table]])


def read_episode_table(spark, path, table):
    files = Path(path).resolve() / _PATHS[table]
    return spark.read.schema(_struct(table)).parquet(local_uri(files))


def run_episodes(spark, batch_path, output_root, *, partitions=2,
                 config=RuleConfig(), codec="snappy"):
    """See the module. Raises ValueError, BatchError or OSError and then publishes
    nothing."""
    if codec not in CODECS or type(partitions) is not int or partitions < 1:
        raise ValueError("unknown codec or partitions is not a positive integer")
    batch = Path(batch_path).resolve()
    output = check_output(output_root, batch)
    source = verify_batch(batch)
    identity = dump_json([EPISODE_BATCH_VERSION, DETECTOR_VERSION,
                          source["batch_id"], config.describe(), codec])
    batch_id = "e1-" + hashlib.sha256(identity.encode()).hexdigest()[:32]

    output.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=output))
    try:
        session = open_session(spark, partitions)
        counts = _write_episodes(session, batch, staging, partitions, config, codec)
        counts["matches_failed"] += sum(
            entry["status"] == "failed" for entry in source["matches"])
        _write_statistics(session, batch, staging, codec)
        manifest = {
            "batch_version": EPISODE_BATCH_VERSION,
            "detector_version": DETECTOR_VERSION,
            "batch_id": batch_id,
            "source_batch_id": source["batch_id"],
            "snapshot_id": source["snapshot_id"],
            "config": config.describe(),
            "codec": codec,
            "partitions": partitions,
            "versions": versions(spark),
            "counts": positive(counts),
            "tables": logical_digests(
                session, {table: read_episode_table(session, staging, table)
                          for table in TABLES}, TABLES.__getitem__),
            "files": describe_files(staging),
        }
        write_manifest(staging, manifest)
        target = output / batch_id
        manifest, reused = publish(staging, target, manifest)
    except (Py4JError, PySparkException) as error:
        raise BatchError("Spark failed: " + type(error).__name__) from error
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return BatchResult(batch_id, target, manifest, reused)


def _write_episodes(session, batch, staging, partitions, config, codec):
    """Write the episodes and return the counts of the detector."""
    matches = {(row["shard"], row["match_id"]): row.asDict() for row in
               read_batch_table(session, batch, "matches")
               .select(*MATCH_COLUMNS).collect()}
    events = read_batch_table(session, batch, "events").select(*EVENT_COLUMNS) \
        .repartition(partitions, "shard", "match_id") \
        .sortWithinPartitions("shard", "match_id", "event_index")
    found = events.rdd.mapPartitions(partial(_detect, matches, config))
    found.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        frame = session.createDataFrame(
            found.filter(_is_episode).map(_value), _struct("episodes"))
        write_table(frame.coalesce(1).sortWithinPartitions(
            "shard", "match_id", "start_index", "rule_version"),
            staging / _PATHS["episodes"], codec)
        counts, seen = Counter(), set()
        for _, (key, part) in found.filter(_is_match).collect():
            seen.add(key)
            counts += part
    finally:
        found.unpersist()
    for key in matches.keys() - seen:  # no accepted event
        counts += detect_match(matches[key], (), config)[1]
    rejected = read_batch_table(session, batch, "quality").where(
        f"feature = 'event' AND event_type = '{DAMAGE_EVENT}'") \
        .selectExpr("coalesce(sum(rejected_count), 0) AS n").first()["n"]
    counts["damage_rejected_in_silver"] += rejected
    return counts


def _detect(matches, config, rows):
    for key, group in groupby(rows, key=_match_of):
        episodes, counts = detect_match(
            matches[key], (row.asDict() for row in group), config)
        for episode in episodes:
            yield "episode", tuple(episode.values())
        yield "match", (key, counts)


def _match_of(row):
    return row["shard"], row["match_id"]


def _is_episode(item):
    return item[0] == "episode"


def _is_match(item):
    return item[0] == "match"


def _value(item):
    return item[1]


def _create_views(session, batch, episodes_path):
    read_batch_table(session, batch, "matches").selectExpr(
        "source_type", "tournament_id", "shard", "match_id", "roster_valid",
        f"coalesce(map, '{UNKNOWN}') AS map",
        f"coalesce(mode, '{UNKNOWN}') AS mode").createOrReplaceTempView("cohorts")
    read_episode_table(session, episodes_path, "episodes") \
        .createOrReplaceTempView("episodes")


def _write_statistics(session, batch, staging, codec):
    _create_views(session, batch, staging)
    key = ", ".join(KEYS["episodes"])
    checks = session.sql(f"""
        SELECT count(*) AS n, count(DISTINCT struct({key})) AS keys,
               (SELECT count(*) FROM episodes e LEFT ANTI JOIN cohorts m
                ON e.shard = m.shard AND e.match_id = m.match_id) AS orphans
        FROM episodes""").first()
    if checks["n"] != checks["keys"] or checks["orphans"]:
        raise BatchError("episodes repeat or have no match")
    frame = session.sql(f"""
        SELECT *, candidate_count / NULLIF(candidate_count + negative_count, 0)
                   AS candidate_rate,
               (candidate_count + negative_count) / NULLIF(episode_count, 0)
                   AS coverage
        FROM (
            SELECT e.schema_version, e.snapshot_id, e.source_type, e.tournament_id,
                   e.shard, m.map, m.mode, e.phase_at_start, e.rule_version, {_COUNTS}
            FROM episodes e JOIN cohorts m
                ON e.shard = m.shard AND e.match_id = m.match_id
            GROUP BY e.schema_version, e.snapshot_id, e.source_type,
                     e.tournament_id, e.shard, m.map, m.mode, e.phase_at_start,
                     e.rule_version)""")
    columns = [column[0] for column in TABLES["episode_statistics"]]
    write_table(frame.select(*columns).coalesce(1),
                staging / _PATHS["episode_statistics"], codec)
    total = read_episode_table(session, staging, "episode_statistics").selectExpr(
        "coalesce(sum(episode_count), 0) AS n",
        "coalesce(sum(candidate_count + negative_count + ambiguous_count), 0)"
        " AS labels").first()
    if (total["n"], total["labels"]) != (checks["n"], checks["n"]):
        raise BatchError("episode_statistics does not add up to episodes")


def compare_reference(spark, path, run):
    """Compare every row and column of both tables by key, and the counts."""
    manifest = verify_batch(path)
    tables = {}
    for table, rows in (("episodes", run.episodes),
                        ("episode_statistics", run.statistics)):
        columns = TABLES[table]
        names = [column[0] for column in columns]
        places = [names.index(name) for name in KEYS[table]]
        sides = []
        for lines in ([tuple(row[name] for name in names) for row in rows],
                      read_episode_table(spark, path, table).collect()):
            sides.append(Counter())
            for row in lines:
                key = dump_json([row[place] for place in places])
                sides[-1][key, row_line(columns, row)] += 1
        want, got = sides
        want_keys, got_keys = ({key for key, _ in side} for side in sides)
        tables[table] = {
            "expected": sum(want.values()), "actual": sum(got.values()),
            "missing": len(want_keys - got_keys), "extra": len(got_keys - want_keys),
            "changed": len({key for key, _ in (want - got) + (got - want)}
                           & want_keys & got_keys)}
    counts = manifest["counts"] == run.manifest["counts"]
    same = manifest["snapshot_id"] == run.manifest["snapshot_id"] \
        and manifest["config"] == run.manifest["config"]
    return {"equal": counts and same and not any(
                part[name] for part in tables.values()
                for name in ("missing", "extra", "changed")),
            "counts_equal": counts, "tables": tables}


# Cohorts

_COHORT = ("source_type", "tournament_id", "shard", "map", "mode")


def compare_cohorts(spark, batch_path, episodes_path):
    """Descriptive comparison from one batch and its episodes. No causal claim.

    A rate with the denominator 0 is null. tournament_vs_public is NOT RUN with a
    reason unless a verified tournament and public matches share map, mode and game
    version. Its sources describe each side with its own N in any case.
    """
    source, detected = verify_batch(batch_path), verify_batch(episodes_path)
    if detected.get("source_batch_id") != source["batch_id"]:
        raise BatchError("the episodes come from another batch")
    session = open_session(spark, 2)
    _create_views(session, batch_path, episodes_path)
    for table in ("combat_statistics", "contributions"):
        read_batch_table(session, batch_path, table).createOrReplaceTempView(table)
    cohort = ", ".join(_COHORT)

    def rows(query):
        return [row.asDict() for row in session.sql(query).collect()]

    modes = ", ".join(f"'{mode}'" for mode in MODES)
    eligible = rows(f"""
        SELECT {cohort}, count(*) AS eligible_match_count FROM cohorts
        WHERE roster_valid AND mode IN ({modes})
        GROUP BY {cohort} ORDER BY {cohort}""")
    counted = {
        (*[row.pop(name) for name in _COHORT], row.pop("rule_version")): row
        for row in rows(f"""
            SELECT {', '.join('m.' + name for name in _COHORT)}, e.rule_version,
                   {_COUNTS}
            FROM episodes e JOIN cohorts m
                ON e.shard = m.shard AND e.match_id = m.match_id
            GROUP BY {', '.join('m.' + name for name in _COHORT)}, e.rule_version""")}
    names = ("match_count", "episode_count", "candidate_count", "negative_count",
             "ambiguous_count")
    third_party = []
    for row in eligible:
        for version in detected["config"]["rule_versions"]:
            found = counted.get((*[row[name] for name in _COHORT], version),
                                dict.fromkeys(names, 0))
            known = found["candidate_count"] + found["negative_count"]
            third_party.append({
                **row, "rule_version": version, **found,
                "candidate_rate": ratio(found["candidate_count"], known),
                "coverage": ratio(known, found["episode_count"])})

    density = rows(f"""
        SELECT {cohort}, phase, match_count, roster_valid_matches, observed_hits,
               observed_s, hits_per_minute, hits, damage_per_hit
        FROM combat_statistics WHERE map <> '*' AND mode <> '*'
        ORDER BY {cohort}, phase""")
    hits = rows(f"""
        SELECT metric, {cohort}, dimension, count(DISTINCT match_id) AS match_count,
               sum(n) AS hits, CAST(sum(value) AS DOUBLE) AS damage,
               CAST(sum(value) AS DOUBLE) / NULLIF(sum(n), 0) AS damage_per_hit
        FROM contributions WHERE metric IN ('damage_by_distance', 'hits_by_kind')
        GROUP BY metric, {cohort}, dimension
        ORDER BY metric, {cohort}, dimension""")
    by_metric = {"damage_by_distance": [], "hits_by_kind": []}
    for row in hits:
        by_metric[row.pop("metric")].append(row)
    known_kind = any(row["dimension"] != UNKNOWN
                     for row in by_metric["hits_by_kind"])
    limits = ["descriptive_only", "game_version_not_in_silver"]
    if not known_kind:
        limits.append("no_verified_bot_signal")
    return {
        "snapshot_id": source["snapshot_id"],
        "third_party_by_map": third_party,
        "hits_per_minute_by_phase": density,
        "damage_by_distance": by_metric["damage_by_distance"],
        "bot_cohorts": {"status": "MEASURED" if known_kind else "NOT RUN",
                        "reason": None if known_kind else "no_verified_bot_signal",
                        "hits_by_kind": by_metric["hits_by_kind"]},
        "tournament_vs_public": _sources(
            third_party, [row for row in density if row["phase"] == "*"]),
        "limits": limits,
    }


def _sources(third_party, density):
    """Rows of each source with their own N, and the pairs that may be compared.

    A pair needs the same known map and mode, a verified tournament_id and the same
    known game_version. Silver has no game_version, so its rows never make a pair.
    """
    sides = {"tournament": [], "steam": []}
    for row in density:
        if row["source_type"] in sides and row["roster_valid_matches"]:
            rates = {item["rule_version"]: {name: item[name] for name in (
                "eligible_match_count", "episode_count", "candidate_rate",
                "coverage")} for item in third_party
                if all(item[name] == row[name] for name in _COHORT)}
            sides[row["source_type"]].append({**row, "third_party": rates})
    pairs = [{"map": left["map"], "mode": left["mode"], "tournament": left,
              "public": right}
             for left in sides["tournament"] for right in sides["steam"]
             if (left["map"], left["mode"]) == (right["map"], right["mode"])
             and UNKNOWN not in (left["map"], left["mode"])]
    linked = [pair for pair in pairs
              if pair["tournament"]["tournament_id"] is not None]
    verified = [pair for pair in linked
                if pair["tournament"].get("game_version") not in (None, UNKNOWN)
                and pair["tournament"]["game_version"]
                == pair["public"].get("game_version")]
    reason = None
    if not verified:
        reason = ("no_tournament_matches" if not sides["tournament"] else
                  "no_public_matches" if not sides["steam"] else
                  "no_common_map_and_mode" if not pairs else
                  "unsupported_no_tournament_link" if not linked else
                  "unsupported_game_version_not_verified")
    return {"status": "MEASURED" if verified else "NOT RUN", "reason": reason,
            "pairs": verified,
            "sources": {"tournament": sides["tournament"], "public": sides["steam"]}}
