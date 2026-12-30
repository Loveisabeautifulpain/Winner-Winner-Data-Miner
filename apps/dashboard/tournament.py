"""Data of the area Tournament Analytics (TASK-012). No Streamlit here.

load_tournaments(conn) -> TournamentData
    Everything of the active snapshot in one transaction. Matches count only with a
    verified tournament_id. unlinked_count has the others of that source.
Filters(tournament_id, match, team_id, map, mode, date_from, date_to)
    match is (shard, match_id). team_id needs match, because it has no meaning
    outside one match. Dates are inclusive, and a match without date is then left out.
list_matches, list_teams, list_players, list_weapons (data, filters) -> Section
compare_tournaments(data, left, right, filters) -> Section
    left minus right for every map and mode. Uses map, mode and dates of filters.
coverage(data, filters) -> dict
    match_count, eligible_count, roster_invalid_count, roster_missing_rate, and for
    hits and kills of eligible matches: the total, unknown_* and *_missing_rate
    (without a weapon / total).
compare_coverage(data, left, right, filters) -> Section
    The same for each side of every map and mode of compare_tournaments.
source_status(data) -> [dict]
    Which sources can be used. Ranked is always a row of its own.

Section(rows, reason): reason says why there are no rows, else it is None.

Kills and damage only count matches with a valid roster (eligible_count). They are
None, not 0, without such a match. A rate with the denominator 0 is None. There is no
tournament score here, only the rank that the source gives for each match.
"""

import hashlib
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from services.serving import current, fetch, reading

UNKNOWN = "unknown"
_FACTS = ("team_kills", "team_damage", "player_matches", "player_kills",
          "player_damage", "weapon_hits", "weapon_kills")


@dataclass(frozen=True)
class Section:
    rows: tuple = ()
    reason: str = None


@dataclass(frozen=True)
class Filters:
    tournament_id: str = None
    match: tuple = None
    team_id: str = None
    map: str = None
    mode: str = None
    date_from: date = None
    date_to: date = None

    def __post_init__(self):
        if self.team_id is not None and self.match is None:
            raise ValueError("team_id needs a match")


@dataclass(frozen=True)
class TournamentData:
    snapshot: dict
    matches: tuple = ()  # linked matches
    teams: tuple = ()
    participants: tuple = ()
    facts: dict = None  # metric -> rows of serving.historical
    unlinked_count: int = 0
    steam_count: int = 0

    @property
    def reason(self):
        """Why the area is unsupported, or None."""
        if self.snapshot["snapshot_id"] is None:
            return "no_snapshot"
        return None if self.matches else "no_verified_link"


def match_key(row):
    return row["shard"], row["match_id"]


def load_tournaments(conn):
    with reading(conn):
        snapshot = current(conn)
        # serving.tournament has no row for a match without teams.
        covered = fetch(conn, "historical", metric="matches")
        found = [row for row in covered if row["source_type"] == "tournament"]
        linked = tuple(row for row in found if row["tournament_id"] is not None)
        counts = {"unlinked_count": len(found) - len(linked),
                  "steam_count": sum(row["source_type"] == "steam"
                                     for row in covered)}
        if not linked:
            return TournamentData(snapshot, facts={}, **counts)
        return TournamentData(
            snapshot, linked, teams=tuple(fetch(conn, "tournament")),
            participants=tuple(fetch(conn, "overview_participants",
                                     source_type="tournament")),
            facts={metric: tuple(fetch(conn, "historical", metric=metric,
                                       source_type="tournament",
                                       status="available")) for metric in _FACTS},
            **counts)


def source_status(data):
    return [
        {"source": "tournament", "status": "unsupported" if data.reason else
         "available", "match_count": len(data.matches), "reason": data.reason},
        {"source": "steam", "status": "available" if data.steam_count else
         "unsupported", "match_count": data.steam_count,
         "reason": None if data.steam_count else "no_match"},
        # The serving layer has no match_type, so Ranked matches cannot be verified.
        {"source": "ranked", "status": "unsupported", "match_count": None,
         "reason": "ranked_unverified"}]


def player_alias(shard, player_key):
    """Label for the page. Stable, and it does not show the key."""
    text = f"{shard}\n{player_key}".encode()
    return "P-" + hashlib.sha256(text).hexdigest()[:10]


def list_matches(data, filters=Filters()):
    selected = _select(data, filters)
    teams = Counter(match_key(row) for row in data.teams)
    unranked = Counter(match_key(row) for row in data.teams if row["rank"] is None)
    rows = []
    for key, match in selected.items():
        missing = [name for name in ("map", "mode") if match[name] == UNKNOWN]
        if match["match_date"] is None:
            missing.append("match_date")
        if not match["roster_valid"]:
            missing.append("roster")
        if unranked[key] or not teams[key]:
            missing.append("rank")
        rows.append({
            **{name: match[name] for name in (
                "tournament_id", "shard", "match_id", "map", "mode", "match_date",
                "roster_valid")},
            "team_count": teams[key], "missing": tuple(missing)})
    rows.sort(key=lambda row: (row["tournament_id"], str(row["match_date"] or "~"),
                               *match_key(row)))
    return _section(data, rows)


def list_teams(data, filters=Filters()):
    """Teams of each match by the rank of the source. Never summed over matches."""
    selected = _select(data, filters)
    rows = [
        {name: row[name] for name in ("tournament_id", "shard", "match_id", "map",
                                      "mode", "match_date", "team_id", "rank",
                                      "kills", "damage")}
        for row in data.teams if match_key(row) in selected
        and filters.team_id in (None, row["team_id"])]
    rows.sort(key=lambda row: (
        row["tournament_id"], *match_key(row), row["rank"] is None,
        row["rank"] or 0, row["team_id"]))
    return _section(data, rows)


def list_players(data, filters=Filters()):
    """Players by (tournament_id, shard, player_key), with their matches as N."""
    selected = _select(data, filters)
    allowed = None
    if filters.team_id is not None:
        allowed = {row["player_key"] for row in data.participants
                   if match_key(row) == filters.match
                   and row["team_id"] == filters.team_id}
    played = defaultdict(set)
    totals = defaultdict(lambda: {"kills": 0, "damage": Decimal(0)})

    def player(row, name):
        """Key of a player that the filters keep, after noting the match."""
        match = match_key(row)
        if match not in selected or row[name] in (None, UNKNOWN) \
                or allowed is not None and row[name] not in allowed:
            return None
        key = selected[match]["tournament_id"], row["shard"], row[name]
        played[key].add(match)
        return key

    for row in data.participants:
        player(row, "player_key")
    for metric in ("player_matches", "player_kills", "player_damage"):
        for row in data.facts.get(metric, ()):
            key = player(row, "dimension")
            if key is None or not row["roster_valid"]:
                continue
            if metric == "player_kills":
                totals[key]["kills"] += row["n"]
            elif metric == "player_damage":
                totals[key]["damage"] += row["value"]
    rows = []
    for key, matches in played.items():
        eligible = sum(selected[match]["roster_valid"] for match in matches)
        rows.append({
            "tournament_id": key[0], "player": player_alias(*key[1:]),
            "match_count": len(matches),
            **_per_match(totals[key]["kills"], totals[key]["damage"], eligible),
            "missing_count": len(matches) - eligible})
    rows.sort(key=lambda row: (row["tournament_id"], -(row["kills"] or 0),
                               -(row["damage"] or 0), row["player"]))
    return _section(data, rows)


def missing_players(data, filters=Filters()):
    """Participants without a key. They are in no row of list_players."""
    selected = _select(data, filters)
    return sum(row["player_key"] is None and match_key(row) in selected
               and filters.team_id in (None, row["team_id"])
               for row in data.participants)


def list_weapons(data, filters=Filters()):
    """Weapons by tournament. Shares are over the hits and kills with a weapon.

    eligible_count is the number of matches where the weapon was seen.
    """
    if data.reason is None and filters.team_id is not None:
        return Section(reason="weapon_without_team")
    rows = []
    for tournament_id, weapons in _weapon_totals(
            data, _select(data, filters)).items():
        known = {metric: _known(weapons, metric) for metric in ("hits", "kills")}
        for weapon_id, found in weapons.items():
            rows.append({
                "tournament_id": tournament_id, "weapon_id": weapon_id,
                "hits": found["hits"],
                **_per_match(found["kills"], found["damage"], len(found["matches"])),
                **{metric[:-1] + "_share": None if weapon_id == UNKNOWN else
                   _ratio(found[metric], known[metric]) for metric in known}})
    rows.sort(key=lambda row: (row["tournament_id"], row["weapon_id"] == UNKNOWN,
                               -row["kills"], -row["hits"], row["weapon_id"]))
    return _section(data, rows)


def coverage(data, filters=Filters()):
    """Sample and missing rates of the matches that the filters keep.

    Always about whole matches, so team_id changes nothing here.
    """
    return _coverage(data, _select(data, filters))


def compare_coverage(data, left, right, filters=Filters()):
    """coverage of both sides, for every map and mode of compare_tournaments."""
    sides = _cohorts(data, left, right, filters)
    return _section(data, [
        {"map": cohort[0], "mode": cohort[1], "tournament_id": tournament_id,
         **_coverage(data, side.get(cohort, {}))}
        for cohort in sorted(sides[0].keys() | sides[1].keys())
        for tournament_id, side in zip((left, right), sides)])


def _coverage(data, matches):
    eligible = sum(match["roster_valid"] for match in matches.values())
    row = {"match_count": len(matches), "eligible_count": eligible,
           "roster_invalid_count": len(matches) - eligible,
           "roster_missing_rate": _ratio(len(matches) - eligible, len(matches))}
    weapons = _weapon_totals(data, matches).values()
    for metric in ("hits", "kills"):
        total = sum(found[metric] for names in weapons for found in names.values())
        unknown = total - sum(_known(names, metric) for names in weapons)
        row |= {metric: total if eligible else None,
                "unknown_" + metric: unknown if eligible else None,
                metric + "_missing_rate": _ratio(unknown, total)}
    return row


def _cohorts(data, left, right, filters):
    """For each side {(map, mode): matches}."""
    if left == right:
        raise ValueError("compare two different tournaments")
    sides = []
    for tournament_id in (left, right):
        cohorts = defaultdict(dict)
        for key, match in _select(data, Filters(
                tournament_id, map=filters.map, mode=filters.mode,
                date_from=filters.date_from, date_to=filters.date_to)).items():
            cohorts[match["map"], match["mode"]][key] = match
        sides.append(cohorts)
    return sides


def compare_tournaments(data, left, right, filters=Filters()):
    sides = _cohorts(data, left, right, filters)
    rows = []
    for cohort in sorted(sides[0].keys() | sides[1].keys()):
        measured = [_measure(data, side.get(cohort, {})) for side in sides]
        names = [("kills_per_match", None), ("damage_per_match", None)]
        names += sorted({name for values, _, _ in measured for name in values}
                        - set(names))
        for metric, weapon_id in names:
            # A known weapon without kills has the share 0 if any weapon has one.
            a, b = (values.get((metric, weapon_id), default)
                    for values, _, default in measured)
            counts = [n for _, n, _ in measured]
            reason = None
            if UNKNOWN in cohort:
                reason = "cohort_unknown"
            elif 0 in counts:
                reason = "missing_sample"
            elif None in (a, b):
                reason = "no_known_kills"
            rows.append({
                "map": cohort[0], "mode": cohort[1], "metric": metric,
                "weapon_id": weapon_id, "left": a, "left_n": counts[0], "right": b,
                "right_n": counts[1],
                "difference": a - b if reason is None else None, "reason": reason})
    return _section(data, rows)


def _measure(data, matches):
    """({(metric, weapon_id): value}, eligible matches, share of an absent weapon)."""
    eligible = {key: match for key, match in matches.items() if match["roster_valid"]}
    kills = sum(row["n"] for row in data.facts.get("team_kills", ())
                if match_key(row) in eligible)
    damage = sum((row["value"] for row in data.facts.get("team_damage", ())
                  if match_key(row) in eligible), Decimal(0))
    values = {("kills_per_match", None): _ratio(kills, len(eligible)),
              ("damage_per_match", None): _ratio(damage, len(eligible))}
    absent = None
    for weapons in _weapon_totals(data, eligible).values():  # one tournament at most
        known = _known(weapons, "kills")
        absent = Decimal(0) if known else None
        values |= {("kill_share", name): _ratio(found["kills"], known)
                   for name, found in weapons.items() if name != UNKNOWN}
    return values, len(eligible), absent


def _weapon_totals(data, selected):
    """{tournament_id: {weapon_id: totals}} of matches with a valid roster."""
    found = defaultdict(lambda: defaultdict(lambda: {
        "hits": 0, "kills": 0, "damage": Decimal(0), "matches": set()}))
    for metric in ("weapon_hits", "weapon_kills"):
        for row in data.facts.get(metric, ()):
            match = selected.get(match_key(row))
            if match is None or not match["roster_valid"]:
                continue
            total = found[match["tournament_id"]][row["dimension"]]
            total[metric.removeprefix("weapon_")] += row["n"]
            total["damage"] += row["value"] or 0
            total["matches"].add(match_key(row))
    return found


def _known(weapons, metric):
    return sum(found[metric] for name, found in weapons.items() if name != UNKNOWN)


def _per_match(kills, damage, eligible):
    return {"eligible_count": eligible, "kills": kills if eligible else None,
            "damage": damage if eligible else None,
            "kills_per_match": _ratio(kills, eligible),
            "damage_per_match": _ratio(damage, eligible)}


def _ratio(value, count):
    return Decimal(value) / count if count else None


def _select(data, filters):
    """{(shard, match_id): match} that the filters keep."""
    first, last = filters.date_from, filters.date_to

    def dated(day):
        if first is None and last is None:
            return True
        return day is not None and (first is None or day >= first) \
            and (last is None or day <= last)

    return {
        match_key(row): row for row in data.matches
        if filters.tournament_id in (None, row["tournament_id"])
        and filters.match in (None, match_key(row))
        and filters.map in (None, row["map"]) and filters.mode in (None, row["mode"])
        and dated(row["match_date"])}


def _section(data, rows):
    if rows:
        return Section(tuple(rows))
    return Section(reason=data.reason or "no_match")
