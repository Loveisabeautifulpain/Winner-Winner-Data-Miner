"""Silver to Gold with Spark SQL.

contributions has one row per match, phase, metric and dimension. Every other
Gold table is computed from it, so totals use counts and distinct matches and
never an average of rates.
"""

from pyspark.sql import functions as F

from pipelines.normalize import SCHEMAS
from pipelines.normalize.contract import ENVIRONMENT_DAMAGE
from pipelines.spark.contract import (
    CELL_M,
    DAMAGE_EDGES,
    DISTANCE_EDGES_M,
    GOLD_KEYS,
    METRICS,
    RULE_NOT_RUN,
    SURVIVAL_EDGES_S,
    TOTAL,
    UNAVAILABLE_METRICS,
    BatchError,
    bin_sql,
    columns_of,
    fraction_sql,
    instant_sql,
    micros_sql,
    struct_of,
)

_MATCH = ("schema_version", "snapshot_id", "source_type", "tournament_id",
          "shard", "match_id", "map", "mode", "roster_valid")
_BASE = ", ".join(_MATCH)
_M_BASE = ", ".join("m." + name for name in _MATCH)
_GROUP = ("schema_version, snapshot_id, source_type, tournament_id, shard, "
          "map, mode, phase")
_NO_VALUE = "CAST(NULL AS DECIMAL(38,9))"


def _on(left, right):
    return (f"{left}.shard = {right}.shard "
            f"AND {left}.match_id = {right}.match_id")


def _cell(x, y):
    return (f"CASE WHEN {x} IS NULL OR {y} IS NULL THEN 'unknown' ELSE "
            f"concat(CAST(floor({x} / {CELL_M}) AS STRING), ':', "
            f"CAST(floor({y} / {CELL_M}) AS STRING)) END")


def _distance(actor, victim):
    return (f"sqrt(pow({actor}_x_m - {victim}_x_m, 2) "
            f"+ pow({actor}_y_m - {victim}_y_m, 2))")


def _weapon(column):
    return f"coalesce({column}, 'unknown')"


def create_views(session, silver):
    """Register Silver and the fact views. silver maps table to DataFrame."""
    for table in SCHEMAS:
        silver[table].createOrReplaceTempView(table)

    def view(name, query):
        session.sql(query).createOrReplaceTempView(name)

    view("m", f"""
        SELECT schema_version, snapshot_id, source_type, tournament_id, shard,
               match_id, coalesce(map, 'unknown') AS map,
               coalesce(mode, 'unknown') AS mode, roster_valid,
               IF(start_at IS NULL OR end_at IS NULL, NULL,
                  {micros_sql('start_at')}) AS start_us,
               IF(start_at IS NULL OR end_at IS NULL, NULL,
                  {micros_sql('end_at')}) AS end_us,
               {instant_sql('start_at')} AS start_key,
               {instant_sql('end_at')} AS end_key
        FROM matches""")

    environment = ", ".join(f"'{name}'" for name in sorted(ENVIRONMENT_DAMAGE))
    view("hits", f"""
        SELECT f.*, {bin_sql('distance_m', DISTANCE_EDGES_M)} AS distance_bin,
               {bin_sql('raw_damage', DAMAGE_EDGES)} AS damage_bin
        FROM (
            SELECT {_M_BASE}, m.start_key, m.end_key, e.phase, e.event_index,
                   {instant_sql('e.event_at')} AS at_key,
                   coalesce(e.attacker_key, 'unknown') AS player,
                   e.attacker_team AS team,
                   {_weapon('e.weapon_id')} AS weapon,
                   e.damage AS raw_damage,
                   CAST(e.damage AS DECIMAL(28,9)) AS damage,
                   {_distance('e.attacker', 'e.victim')} AS distance_m,
                   CASE WHEN a.kind = 'bot' OR v.kind = 'bot' THEN 'bot'
                        WHEN a.kind = 'human' AND v.kind = 'human' THEN 'human'
                        ELSE 'unknown' END AS kind,
                   CASE WHEN e.valid_for_combat THEN 'eligible'
                        WHEN e.damage IS NULL THEN 'missing'
                        WHEN e.damage = 0 OR e.damage_type IN ({environment})
                             OR e.attacker_key = e.victim_key
                             OR e.attacker_team = e.victim_team THEN 'excluded'
                        ELSE 'missing' END AS status
            FROM events e JOIN m ON {_on('e', 'm')}
            LEFT JOIN participants a
                ON {_on('e', 'a')} AND a.player_key = e.attacker_key
            LEFT JOIN participants v
                ON {_on('e', 'v')} AND v.player_key = e.victim_key
            WHERE e.event_type = 'LogPlayerTakeDamage') f""")

    view("kills", f"""
        SELECT f.*, {bin_sql('distance_m', DISTANCE_EDGES_M)} AS distance_bin
        FROM (
            SELECT {_M_BASE}, e.phase, k.event_index,
                   coalesce(k.killer_key, 'unknown') AS player,
                   coalesce(k.victim_key, 'unknown') AS victim,
                   a.team_id AS team, {_weapon('k.weapon_id')} AS weapon,
                   {_distance('k.killer', 'k.victim')} AS distance_m,
                   {_cell('k.killer_x_m', 'k.killer_y_m')} AS killer_cell,
                   {_cell('k.victim_x_m', 'k.victim_y_m')} AS victim_cell,
                   CASE WHEN k.killer_key = k.victim_key THEN 'excluded'
                        WHEN NOT m.roster_valid OR a.team_id IS NULL
                             OR v.team_id IS NULL THEN 'missing'
                        WHEN a.team_id = v.team_id THEN 'excluded'
                        ELSE 'eligible' END AS status
            FROM kill_events k JOIN m ON {_on('k', 'm')}
            JOIN events e
                ON {_on('k', 'e')} AND e.event_index = k.event_index
            LEFT JOIN participants a
                ON {_on('k', 'a')} AND a.player_key = k.killer_key
            LEFT JOIN participants v
                ON {_on('k', 'v')} AND v.player_key = k.victim_key) f""")

    view("people", f"""
        SELECT {_M_BASE}, coalesce(p.player_key, 'unknown') AS player,
               p.survival_s AS raw_survival,
               CAST(p.survival_s AS DECIMAL(28,9)) AS survival,
               {bin_sql('p.survival_s', SURVIVAL_EDGES_S)} AS survival_bin
        FROM participants p JOIN m ON {_on('p', 'm')}""")

    view("rosters", f"""
        SELECT {_M_BASE}, t.team_id AS team
        FROM teams t JOIN m ON {_on('t', 'm')}""")

    # The phase before the first marker is unknown. A marker holds until the next
    # one, and time outside [start, end] does not count.
    view("spans", f"""
        WITH points AS (
            SELECT shard, match_id, start_us, end_us, 'unknown' AS phase,
                   CAST(NULL AS BIGINT) AS at_us, '' AS at_text,
                   CAST(-1 AS BIGINT) AS event_index
            FROM m WHERE start_us IS NOT NULL
            UNION ALL
            SELECT m.shard, m.match_id, m.start_us, m.end_us, e.phase,
                   {micros_sql('e.event_at')}, e.event_at, e.event_index
            FROM events e JOIN m ON {_on('e', 'm')}
            WHERE e.event_type = 'LogPhaseChange' AND m.start_us IS NOT NULL),
        spans AS (
            SELECT shard, match_id, phase,
                   greatest(coalesce(at_us, start_us), start_us) AS begin_us,
                   least(coalesce(lead(at_us) OVER (
                       PARTITION BY shard, match_id
                       ORDER BY at_us NULLS FIRST, at_order, event_index),
                       end_us), end_us) AS finish_us
            FROM (SELECT *, {fraction_sql('at_text')} AS at_order FROM points))
        SELECT shard, match_id, phase,
               sum(greatest(finish_us - begin_us, 0)) AS us
        FROM spans GROUP BY shard, match_id, phase""")

    view("density", f"""
        SELECT {_M_BASE}, s.phase, 'observed' AS dimension,
               CAST(0 AS BIGINT) AS hit, s.us
        FROM spans s JOIN m ON {_on('s', 'm')} WHERE s.us > 0
        UNION ALL
        SELECT {_BASE}, phase,
               IF(at_key BETWEEN start_key AND end_key, 'observed', 'unknown'),
               CAST(1 AS BIGINT), CAST(0 AS BIGINT)
        FROM hits WHERE status = 'eligible'""")


def _metric(metric, source, phase="phase", dimension="'*'", subdimension="'*'",
            n="count(*)", value=_NO_VALUE, where="true"):
    return f"""
        SELECT {_BASE}, {phase} AS phase, '{metric}' AS metric,
               {dimension} AS dimension, {subdimension} AS subdimension,
               {n} AS n, CAST({value} AS DECIMAL(38,9)) AS value,
               'available' AS status, CAST(NULL AS STRING) AS reason
        FROM {source} WHERE {where}
        GROUP BY {_BASE}, {phase}, {dimension}, {subdimension}"""


def contributions(session):
    whole = "'*'"
    hit = {"source": "hits", "value": "sum(damage)",
           "where": "status = 'eligible'"}
    kill = {"source": "kills", "where": "status = 'eligible'"}
    parts = [
        _metric("matches", "m", whole),
        _metric("player_matches", "people", whole, "player"),
        _metric("team_matches", "rosters", whole, "team"),
        _metric("survival", "people", whole, "survival_bin",
                value="sum(survival)"),
        _metric("combat_hits", "hits", dimension="status", value="sum(damage)"),
        _metric("combat_kills", "kills", dimension="status"),
        _metric("combat_density", "density", dimension="dimension",
                n="sum(hit)",
                value="IF(dimension = 'observed', CAST(sum(us) AS DECIMAL(20,0))"
                      " / CAST(1000000 AS DECIMAL(7,0)), NULL)"),
        _metric("weapon_hits", dimension="weapon", subdimension="distance_bin",
                **hit),
        _metric("damage_histogram", dimension="damage_bin", **hit),
        _metric("damage_by_distance", dimension="distance_bin", **hit),
        _metric("hits_by_kind", dimension="kind", **hit),
        _metric("player_damage", dimension="player", **hit),
        _metric("team_damage", dimension="team", **hit),
        _metric("weapon_kills", dimension="weapon", subdimension="distance_bin",
                **kill),
        _metric("player_kills", dimension="player", **kill),
        _metric("team_kills", dimension="team", **kill),
        _metric("kill_location", dimension="killer_cell", **kill),
        _metric("player_deaths", "kills", dimension="victim"),
        _metric("death_location", "kills", dimension="victim_cell"),
    ]
    for metric in UNAVAILABLE_METRICS:
        parts.append(f"""
            SELECT {_BASE}, '*', '{metric}', '*', '*', CAST(NULL AS BIGINT),
                   {_NO_VALUE}, 'unavailable', '{RULE_NOT_RUN}'
            FROM m""")
    return session.sql(" UNION ALL ".join(parts))


def create_expanded(session):
    """View with every contribution at its own and at the total map, mode, phase."""
    source = ("schema_version, snapshot_id, source_type, tournament_id, shard, "
              "match_id, roster_valid, metric, dimension, subdimension, n, value")
    session.sql(f"""
        SELECT {source}, g_map AS map, g_mode AS mode, g_phase AS phase
        FROM contributions
        LATERAL VIEW explode(array_distinct(array(map, '*'))) x AS g_map
        LATERAL VIEW explode(array_distinct(array(mode, '*'))) y AS g_mode
        LATERAL VIEW explode(array_distinct(array(phase, '*'))) z AS g_phase
        WHERE status = 'available'""").createOrReplaceTempView("expanded")


def _sum(metric, column="n", extra="true"):
    return (f"sum(CASE WHEN metric = '{metric}' AND {extra} "
            f"THEN {column} ELSE 0 END)")


_MATCHES = "count(DISTINCT match_id)"
_ELIGIBLE = "count(DISTINCT CASE WHEN roster_valid THEN match_id END)"


def player_statistics(session):
    return session.sql(f"""
        SELECT {_GROUP}, player_key, IF(eligible_count = 0, NULL, kills) AS kills,
               deaths, IF(eligible_count = 0, NULL, damage) AS damage,
               match_count, eligible_count,
               match_count - eligible_count AS missing_count
        FROM (
            SELECT {_GROUP}, dimension AS player_key,
                   {_sum('player_kills')} AS kills,
                   {_sum('player_deaths')} AS deaths,
                   {_sum('player_damage', 'value')} AS damage,
                   {_MATCHES} AS match_count, {_ELIGIBLE} AS eligible_count
            FROM expanded
            WHERE dimension <> 'unknown' AND metric IN (
                'player_matches', 'player_kills', 'player_deaths',
                'player_damage')
            GROUP BY {_GROUP}, dimension)""")


def team_statistics(session):
    group = ", ".join("s." + name for name in _GROUP.split(", "))
    return session.sql(f"""
        SELECT {group}, s.match_id, s.team_id,
               IF(s.eligible_count = 0, NULL, s.kills) AS kills,
               IF(s.eligible_count = 0, NULL, s.damage) AS damage,
               t.rank, s.match_count, s.eligible_count,
               s.match_count - s.eligible_count AS missing_count
        FROM (
            SELECT {_GROUP}, match_id, dimension AS team_id,
                   {_sum('team_kills')} AS kills,
                   {_sum('team_damage', 'value')} AS damage,
                   {_MATCHES} AS match_count, {_ELIGIBLE} AS eligible_count
            FROM expanded
            WHERE map <> '*' AND mode <> '*'
                AND metric IN ('team_matches', 'team_kills', 'team_damage')
            GROUP BY {_GROUP}, match_id, dimension) s
        LEFT JOIN teams t ON {_on('s', 't')} AND s.team_id = t.team_id""")


def weapon_statistics(session):
    missing = "(dimension = 'unknown' OR g_bin = 'unknown')"
    # Shares compare weapons inside one distance bin. '*' is a bin of its own.
    known = "weapon_id <> 'unknown'"
    cohort = f"PARTITION BY {_GROUP}, distance_bin"
    return session.sql(f"""
        WITH totals AS (
            SELECT {_GROUP}, dimension AS weapon_id, g_bin AS distance_bin,
                   {_sum('weapon_hits')} AS hits,
                   {_sum('weapon_kills')} AS kills,
                   {_sum('weapon_hits', 'value')} AS damage,
                   {_MATCHES} AS match_count,
                   sum(IF({missing}, 0, n)) AS eligible_count,
                   sum(IF({missing}, n, 0)) AS missing_count
            FROM expanded
            LATERAL VIEW explode(array_distinct(array(subdimension, '*'))) b
                AS g_bin
            WHERE metric IN ('weapon_hits', 'weapon_kills')
            GROUP BY {_GROUP}, dimension, g_bin),
        shares AS (
            SELECT *,
                   sum(IF({known}, hits, 0)) OVER ({cohort}) AS known_hits,
                   sum(IF({known}, kills, 0)) OVER ({cohort}) AS known_kills
            FROM totals)
        SELECT *,
               IF(weapon_id = 'unknown' OR known_hits = 0, NULL,
                  hits / known_hits) AS hit_share,
               IF(weapon_id = 'unknown' OR known_kills = 0, NULL,
                  kills / known_kills) AS kill_share
        FROM shares""")


_NO_EPISODES = ", ".join(
    f"CAST(NULL AS {kind}) AS {name}" for name, kind in (
        ("rule_version", "STRING"), ("episode_count", "BIGINT"),
        ("candidate_count", "BIGINT"), ("negative_count", "BIGINT"),
        ("ambiguous_count", "BIGINT"), ("candidate_rate", "DOUBLE"),
        ("coverage", "DOUBLE")))


def combat_statistics(session):
    eligible = "dimension = 'eligible'"
    observed = "dimension = 'observed'"
    return session.sql(f"""
        SELECT {_GROUP},
               IF(roster_valid_matches = 0, NULL, hits) AS hits,
               IF(roster_valid_matches = 0, NULL, kills) AS kills,
               IF(roster_valid_matches = 0, NULL, damage) AS damage,
               IF(hits = 0, NULL, CAST(damage AS DOUBLE) / hits)
                   AS damage_per_hit,
               observed_hits, observed_s,
               IF(roster_valid_matches = 0 OR coalesce(observed_s, 0) = 0, NULL,
                  observed_hits * 60 / CAST(observed_s AS DOUBLE))
                   AS hits_per_minute,
               roster_valid_matches, {_NO_EPISODES},
               'unavailable' AS episode_status,
               '{RULE_NOT_RUN}' AS episode_reason,
               match_count, hits AS eligible_count, missing_count
        FROM (
            SELECT {_GROUP},
                   {_sum('combat_hits', extra=eligible)} AS hits,
                   {_sum('combat_hits', extra="dimension = 'missing'")}
                       AS missing_count,
                   {_sum('combat_hits', 'value', eligible)} AS damage,
                   {_sum('combat_kills', extra=eligible)} AS kills,
                   sum(IF(metric = 'combat_density' AND {observed}
                          AND roster_valid, n, 0)) AS observed_hits,
                   sum(IF(metric = 'combat_density' AND {observed}
                          AND roster_valid, value, NULL)) AS observed_s,
                   {_MATCHES} AS match_count,
                   {_ELIGIBLE} AS roster_valid_matches
            FROM expanded
            WHERE metric IN ('matches', 'combat_hits', 'combat_kills',
                             'combat_density')
            GROUP BY {_GROUP})""")


def tournament_statistics(session):
    """Team rows with a verified tournament. Empty while Silver has no link."""
    return session.sql(
        "SELECT * FROM team_statistics WHERE tournament_id IS NOT NULL")


BUILDERS = {
    "contributions": contributions,
    "player_statistics": player_statistics,
    "team_statistics": team_statistics,
    "weapon_statistics": weapon_statistics,
    "combat_statistics": combat_statistics,
    "tournament_statistics": tournament_statistics,
}


def shape(frame, table):
    """Contract columns, in order and with their types."""
    return frame.select(*[
        F.col(field.name).cast(field.dataType).alias(field.name)
        for field in struct_of(table).fields])


def check_silver(session):
    """Raise BatchError if Gold could not be computed correctly from Silver.

    That is a broken foreign key, a sum that could overflow, or a source map or
    mode equal to TOTAL, which Gold could not tell from the total.
    """
    checks = {f"{name}_equals_total_symbol": f"matches WHERE {name} = '{TOTAL}'"
              for name in ("map", "mode")}
    for table in ("events", "participants", "teams"):
        checks[table + "_without_match"] = f"""
            {table} x LEFT ANTI JOIN matches y ON {_on('x', 'y')}"""
    for table in ("damage_events", "kill_events", "knock_events",
                  "revive_events", "positions", "zones"):
        checks[table + "_without_event"] = f"""
            {table} x LEFT ANTI JOIN events y
            ON {_on('x', 'y')} AND x.event_index = y.event_index"""
    checks["participant_without_team"] = f"""
        (SELECT * FROM participants WHERE team_id IS NOT NULL) x
        LEFT ANTI JOIN teams y ON {_on('x', 'y')} AND x.team_id = y.team_id"""
    checks["damage_out_of_range"] = (
        "hits WHERE raw_damage IS NOT NULL AND damage IS NULL")
    checks["survival_out_of_range"] = (
        "people WHERE raw_survival IS NOT NULL AND survival IS NULL")
    query = " UNION ALL ".join(
        f"SELECT '{name}' AS problem, count(*) AS n FROM {source}"
        for name, source in checks.items())
    _raise("Silver check failed", [
        row for row in session.sql(query).collect() if row["n"]])


def check_keys(session, table):
    """Raise BatchError if a Gold key repeats or a required column is null."""
    key = ", ".join(GOLD_KEYS[table])
    empty = " OR ".join(f"{name} IS NULL"
                        for name, _, nullable in columns_of(table) if not nullable)
    row = session.sql(f"""
        SELECT count(*) - count(DISTINCT struct({key})) AS repeated,
               coalesce(sum(IF({empty}, 1, 0)), 0) AS incomplete
        FROM {table}""").first()
    if row["repeated"] or row["incomplete"]:
        raise BatchError(f"{table} has {row['repeated']} repeated keys and "
                         f"{row['incomplete']} rows with a missing value")


def _fact(source, fact, phase="phase", where="true", **columns):
    values = ", ".join(
        f"CAST({columns.get(name, 'NULL')} AS {kind}) AS {name}"
        for name, kind in _FACT_COLUMNS)
    return (f"SELECT {_BASE}, {phase} AS phase, {fact} AS fact, {values} "
            f"FROM {source} WHERE {where}")


_FACT_COLUMNS = (("player", "STRING"), ("team", "STRING"), ("weapon", "STRING"),
                 ("distance_bin", "STRING"), ("damage", "DECIMAL(28,9)"),
                 ("us", "BIGINT"))


def _create_facts(session):
    """View of Silver facts at every level of map, mode and phase.

    Built without contributions, so that a Gold table and its source cannot be
    wrong together. us is observed time, and 0 for a hit inside that time.
    """
    valid = "status = 'eligible'"
    dimensions = {name: f"IF({valid}, {name}, NULL)"
                  for name in ("player", "team", "weapon", "distance_bin")}
    facts = " UNION ALL ".join((
        _fact("m", "'match'", "'*'"),
        _fact("people", "'person'", "'*'", player="player"),
        _fact("rosters", "'roster'", "'*'", team="team"),
        _fact("hits", "concat('hit_', status)", damage="damage",
              us=f"IF({valid} AND at_key BETWEEN start_key AND end_key, 0, NULL)",
              **dimensions),
        _fact("kills", "'kill'", where=valid, **dimensions),
        _fact("kills", "'death'", player="victim"),
        _fact("density", "'time'", where="hit = 0", us="us"),
    ))
    names = [name for name in _MATCH if name not in ("map", "mode")]
    names += ["fact", *[name for name, _ in _FACT_COLUMNS]]
    session.sql(f"""
        SELECT {', '.join(names)}, g_map AS map, g_mode AS mode, g_phase AS phase
        FROM ({facts}) f
        LATERAL VIEW explode(array_distinct(array(map, '*'))) x AS g_map
        LATERAL VIEW explode(array_distinct(array(mode, '*'))) y AS g_mode
        LATERAL VIEW explode(array_distinct(array(phase, '*'))) z AS g_phase
        """).createOrReplaceTempView("silver_facts")


def _count(fact):
    return f"count(CASE WHEN fact = '{fact}' THEN 1 END)"


_DAMAGE = "coalesce(sum(CASE WHEN fact = 'hit_eligible' THEN damage END), 0)"


def _expected_players():
    return f"""
        SELECT {_GROUP}, player AS player_key,
               IF(eligible_count = 0, NULL, kills) AS kills, deaths,
               IF(eligible_count = 0, NULL, damage) AS damage, match_count,
               eligible_count, match_count - eligible_count AS missing_count
        FROM (
            SELECT {_GROUP}, player, {_count('kill')} AS kills,
                   {_count('death')} AS deaths, {_DAMAGE} AS damage,
                   {_MATCHES} AS match_count, {_ELIGIBLE} AS eligible_count
            FROM silver_facts WHERE player <> 'unknown'
            GROUP BY {_GROUP}, player)"""


def _expected_teams():
    group = ", ".join("s." + name for name in _GROUP.split(", "))
    return f"""
        SELECT {group}, s.match_id, s.team AS team_id,
               IF(s.eligible_count = 0, NULL, s.kills) AS kills,
               IF(s.eligible_count = 0, NULL, s.damage) AS damage,
               t.rank, s.match_count, s.eligible_count,
               s.match_count - s.eligible_count AS missing_count
        FROM (
            SELECT {_GROUP}, match_id, team, {_count('kill')} AS kills,
                   {_DAMAGE} AS damage, {_MATCHES} AS match_count,
                   {_ELIGIBLE} AS eligible_count
            FROM silver_facts
            WHERE team IS NOT NULL AND map <> '*' AND mode <> '*'
            GROUP BY {_GROUP}, match_id, team) s
        LEFT JOIN teams t ON {_on('s', 't')} AND s.team = t.team_id"""


def _expected_weapons():
    keys = [*_GROUP.split(", "), "distance_bin"]
    group = ", ".join("c." + name for name in keys)
    same = " AND ".join(f"c.{name} <=> k.{name}" for name in keys)
    missing = "weapon = 'unknown' OR g_bin = 'unknown'"
    return f"""
        WITH used AS (
            SELECT {_GROUP}, match_id, fact, weapon, g_bin, damage
            FROM silver_facts
            LATERAL VIEW explode(array_distinct(array(distance_bin, '*'))) b
                AS g_bin
            WHERE weapon IS NOT NULL),
        cells AS (
            SELECT {_GROUP}, weapon, g_bin AS distance_bin,
                   {_count('hit_eligible')} AS hits, {_count('kill')} AS kills,
                   {_DAMAGE} AS damage, {_MATCHES} AS match_count,
                   sum(IF({missing}, 0, 1)) AS eligible_count,
                   sum(IF({missing}, 1, 0)) AS missing_count
            FROM used GROUP BY {_GROUP}, weapon, g_bin),
        known AS (
            SELECT {_GROUP}, g_bin AS distance_bin,
                   {_count('hit_eligible')} AS hits, {_count('kill')} AS kills
            FROM used WHERE weapon <> 'unknown' GROUP BY {_GROUP}, g_bin)
        SELECT {group}, c.weapon AS weapon_id, c.hits, c.kills, c.damage,
               coalesce(k.hits, 0) AS known_hits,
               coalesce(k.kills, 0) AS known_kills,
               IF(c.weapon = 'unknown' OR coalesce(k.hits, 0) = 0, NULL,
                  c.hits / k.hits) AS hit_share,
               IF(c.weapon = 'unknown' OR coalesce(k.kills, 0) = 0, NULL,
                  c.kills / k.kills) AS kill_share,
               c.match_count, c.eligible_count, c.missing_count
        FROM cells c LEFT JOIN known k ON {same}"""


def _expected_combat():
    return f"""
        SELECT {_GROUP},
               IF(roster_valid_matches = 0, NULL, hits) AS hits,
               IF(roster_valid_matches = 0, NULL, kills) AS kills,
               IF(roster_valid_matches = 0, NULL, damage) AS damage,
               IF(hits = 0, NULL, CAST(damage AS DOUBLE) / hits)
                   AS damage_per_hit,
               observed_hits, observed_us / 1000000 AS observed_s,
               IF(roster_valid_matches = 0 OR coalesce(observed_us, 0) = 0, NULL,
                  observed_hits * 60 / (observed_us / 1000000))
                   AS hits_per_minute,
               roster_valid_matches, {_NO_EPISODES},
               'unavailable' AS episode_status,
               '{RULE_NOT_RUN}' AS episode_reason,
               match_count, hits AS eligible_count, missing_count
        FROM (
            SELECT {_GROUP}, {_count('hit_eligible')} AS hits,
                   {_count('hit_missing')} AS missing_count,
                   {_count('kill')} AS kills, {_DAMAGE} AS damage,
                   count(CASE WHEN fact = 'hit_eligible' AND roster_valid
                              THEN us END) AS observed_hits,
                   sum(CASE WHEN roster_valid THEN us END) AS observed_us,
                   {_MATCHES} AS match_count,
                   {_ELIGIBLE} AS roster_valid_matches
            FROM silver_facts GROUP BY {_GROUP})"""


def _expected_tournaments():
    return (f"SELECT * FROM ({_expected_teams()}) "
            "WHERE tournament_id IS NOT NULL")


_EXPECTED = {
    "player_statistics": _expected_players,
    "team_statistics": _expected_teams,
    "weapon_statistics": _expected_weapons,
    "combat_statistics": _expected_combat,
    "tournament_statistics": _expected_tournaments,
}


def _differs(name, kind):
    """SQL for a changed column. Doubles may differ by rounding only.

    NaN and infinity are never right, even on both sides. They are tested first,
    because a tolerance that is itself infinite accepts everything.
    """
    changed = f"NOT (w.{name} <=> g.{name})"
    if kind != "double":
        return changed
    invalid = " OR ".join(
        f"coalesce(isnan({side}.{name}) "
        f"OR abs({side}.{name}) = CAST('Infinity' AS DOUBLE), false)"
        for side in ("w", "g"))
    return (f"{invalid} OR ({changed} AND coalesce(abs(w.{name} - g.{name}) > "
            f"1e-9 * greatest(1D, abs(w.{name}), abs(g.{name})), true))")


def _check_table(session, table):
    """Compare every row and column of a Gold table with Silver, by its key."""
    shape(session.sql(_EXPECTED[table]()), table) \
        .createOrReplaceTempView("expected_rows")
    keys = GOLD_KEYS[table]
    same = " AND ".join(f"w.{name} <=> g.{name}" for name in keys)
    cohort = ", ".join(f"coalesce(w.{name}, g.{name}) AS {name}"
                       for name in ("shard", "map", "mode", "phase"))
    changed = ", ".join(
        f"IF({_differs(name, kind)}, '{name}', NULL)"
        for name, kind, _ in columns_of(table) if name not in keys)
    _raise(table + " differs from Silver", session.sql(f"""
        SELECT * FROM (
            SELECT {cohort},
                   CASE WHEN g.shard IS NULL THEN 'missing row'
                        WHEN w.shard IS NULL THEN 'extra row'
                        ELSE concat_ws(',', {changed}) END AS problem
            FROM expected_rows w FULL OUTER JOIN {table} g ON {same})
        WHERE problem <> '' LIMIT 20""").collect())


def _check_values(session):
    """Compare the sums that are not the damage of valid hits, row by row.

    These are survival, combat_hits and combat_density. A total per cohort would
    hide a null that became 0, so the grain is match, phase and dimension.
    """
    survival_bin = bin_sql("p.survival_s", SURVIVAL_EDGES_S)
    keys = ("metric", "shard", "match_id", "map", "mode", "phase", "dimension")
    names = ", ".join(keys)
    same = " AND ".join(f"w.{name} <=> g.{name}" for name in keys)
    cohort = ", ".join(f"coalesce(w.{name}, g.{name}) AS {name}"
                       for name in keys if name != "match_id")
    _raise("contributions differs from Silver by match", session.sql(f"""
        WITH facts AS (
            SELECT 'survival' AS metric, m.shard, m.match_id, m.map, m.mode,
                   '*' AS phase, {survival_bin} AS dimension,
                   CAST(1 AS BIGINT) AS n,
                   CAST(p.survival_s AS DECIMAL(28,9)) AS value
            FROM participants p JOIN m ON {_on('p', 'm')}
            UNION ALL
            SELECT 'combat_hits', shard, match_id, map, mode, phase, status,
                   CAST(1 AS BIGINT), damage
            FROM hits
            UNION ALL
            SELECT 'combat_density', shard, match_id, map, mode, phase, dimension,
                   hit, IF(dimension = 'observed',
                           CAST(CAST(us AS DECIMAL(19,0)) * 0.000001
                                AS DECIMAL(28,9)), NULL)
            FROM density),
        want AS (
            SELECT {names}, sum(n) AS n, sum(value) AS value
            FROM facts GROUP BY {names}),
        got AS (
            SELECT {names}, n, value FROM contributions
            WHERE metric IN ('survival', 'combat_hits', 'combat_density'))
        SELECT {cohort}, w.n AS want, g.n AS got,
               NOT (w.value <=> g.value) AS value_differs
        FROM want w FULL OUTER JOIN got g ON {same}
        WHERE NOT (w.n <=> g.n) OR NOT (w.value <=> g.value)
        LIMIT 20""").collect())


def reconcile(session):
    """Check Gold against Silver.

    contributions by metric, shard, map, mode and phase, and its sums of
    survival, combat_hits and combat_density also by match and dimension. Every
    other table row by row at its own grain. Raises BatchError on any
    difference. Returns the totals of Silver.
    """
    session.sql(f"""
        SELECT basis, shard, map, mode, phase, count(*) AS n, sum(value) AS value
        FROM (
            SELECT 'hits' AS basis, m.shard, m.map, m.mode, e.phase,
                   CAST(e.damage AS DECIMAL(28,9)) AS value
            FROM events e JOIN m ON {_on('e', 'm')} WHERE e.valid_for_combat
            UNION ALL
            SELECT 'damage_events', m.shard, m.map, m.mode, e.phase, NULL
            FROM damage_events d JOIN m ON {_on('d', 'm')} JOIN events e
                ON {_on('d', 'e')} AND d.event_index = e.event_index
            UNION ALL
            SELECT 'deaths', m.shard, m.map, m.mode, e.phase, NULL
            FROM kill_events k JOIN m ON {_on('k', 'm')} JOIN events e
                ON {_on('k', 'e')} AND k.event_index = e.event_index
            UNION ALL
            SELECT 'kills', shard, map, mode, phase, NULL
            FROM kills WHERE status = 'eligible'
            UNION ALL
            SELECT 'participants', m.shard, m.map, m.mode, '*', NULL
            FROM participants p JOIN m ON {_on('p', 'm')}
            UNION ALL
            SELECT 'teams', m.shard, m.map, m.mode, '*', NULL
            FROM teams t JOIN m ON {_on('t', 'm')}
            UNION ALL
            SELECT 'matches', shard, map, mode, '*', NULL FROM m)
        GROUP BY basis, shard, map, mode, phase
        """).createOrReplaceTempView("silver_totals")
    session.createDataFrame(
        [(name, basis, valued) for name, (basis, valued) in METRICS.items()],
        "metric string, basis string, valued boolean",
    ).createOrReplaceTempView("metric_basis")

    same = " AND ".join(f"w.{name} = g.{name}"
                        for name in ("shard", "map", "mode", "phase"))
    cohort = ", ".join(f"coalesce(w.{name}, g.{name}) AS {name}"
                       for name in ("shard", "map", "mode", "phase"))
    _raise("contributions differ from Silver", session.sql(f"""
        WITH want AS (
            SELECT b.metric, t.shard, t.map, t.mode, t.phase, t.n,
                   IF(b.valued, t.value, NULL) AS value
            FROM silver_totals t JOIN metric_basis b ON t.basis = b.basis),
        got AS (
            SELECT c.metric, c.shard, c.map, c.mode, c.phase, sum(c.n) AS n,
                   sum(IF(b.valued, c.value, NULL)) AS value
            FROM contributions c JOIN metric_basis b ON c.metric = b.metric
            GROUP BY c.metric, c.shard, c.map, c.mode, c.phase)
        SELECT coalesce(w.metric, g.metric) AS metric, {cohort},
               w.n AS want, g.n AS got
        FROM want w FULL OUTER JOIN got g ON w.metric = g.metric AND {same}
        WHERE coalesce(w.n, 0) <> coalesce(g.n, 0)
            OR coalesce(w.value, 0) <> coalesce(g.value, 0)
        LIMIT 20""").collect())
    _check_values(session)

    _create_facts(session)
    for table in _EXPECTED:
        _check_table(session, table)

    totals = session.sql("""
        SELECT basis, sum(n) AS n, CAST(sum(value) AS STRING) AS value
        FROM silver_totals GROUP BY basis ORDER BY basis""").collect()
    return {
        "counts": {row["basis"]: row["n"] for row in totals},
        "damage": next((row["value"] for row in totals
                        if row["basis"] == "hits"), None),
        "rejected_events": {row["event_type"]: row["n"] for row in session.sql("""
            SELECT event_type, sum(rejected_count) AS n FROM quality
            WHERE feature = 'event' AND rejected_count > 0
            GROUP BY event_type ORDER BY event_type""").collect()},
    }


def _raise(title, rows):
    """Rows have counts and cohort names only, no player keys."""
    if rows:
        details = "; ".join(str(row.asDict()) for row in rows[:5])
        raise BatchError(f"{title}: {details}")
