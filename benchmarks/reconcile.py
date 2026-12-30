"""Compare what every layer says about each match, from Bronze to the dashboard.

Facts of a match are a dict with some of FACTS. A field that a layer does not carry is
absent. None means unknown, for example hits without a valid roster, and is not 0.

Rounding is fixed before any measurement: damage is a Decimal with 9 places, rounded
half up, as in Gold and in the ledger. The tolerance is 0.
"""

from collections import Counter
from decimal import ROUND_HALF_UP, Context, Decimal

from benchmarks.repeat import BenchmarkError

# input = events + rejected, the elements of the raw array.
FACTS = ("input", "events", "rejected", "hits", "kills", "damage")
DAMAGE_SCALE = Decimal("1e-9")
TOLERANCE = 0
_WIDE = Context(prec=400)


def exact(value):
    if value is None:
        return None
    value = value if isinstance(value, Decimal) else Decimal(repr(value))
    return value.quantize(DAMAGE_SCALE, rounding=ROUND_HALF_UP, context=_WIDE)


def _key(row):
    return row["shard"], row["match_id"]


def bronze_facts(inputs):
    """From benchmarks.dataset.bronze_volume(...)["inputs"]."""
    return {key: {"input": n} for key, n in inputs.items()}


def silver_facts(matches, participants, events, kill_events, rejects):
    """Facts of Silver rows, from the reference or from Spark."""
    found, team_of = {}, {}
    for row in matches:
        known = row["roster_valid"]
        found[_key(row)] = {
            "input": 0, "events": 0, "rejected": 0, "hits": 0 if known else None,
            "kills": 0 if known else None, "damage": exact(0) if known else None}
    for row in participants:
        if row["player_key"] is not None:
            team_of[(*_key(row), row["player_key"])] = row["team_id"]
    for row in events:
        facts = found[_key(row)]
        facts["events"] += 1
        facts["input"] += 1
        if row["valid_for_combat"]:
            facts["hits"] += 1
            facts["damage"] += exact(row["damage"])
    for row in kill_events:
        teams = [team_of.get((*_key(row), row[name]))
                 for name in ("killer_key", "victim_key")]
        if found[_key(row)]["kills"] is not None and None not in teams \
                and teams[0] != teams[1]:
            found[_key(row)]["kills"] += 1
    for row in rejects:
        if row["event_index"] is not None and _key(row) in found:
            found[_key(row)]["rejected"] += 1
            found[_key(row)]["input"] += 1
    return found


def gold_facts(contributions, quality=None):
    """Facts of Gold rows, from a batch or from the serving view unified.

    quality rows give input, events and rejected. Without them the fields are absent.
    """
    found = {}
    rows = [row for row in contributions
            if row["metric"] in ("matches", "team_damage", "team_kills")]
    for row in rows:
        if row["metric"] == "matches":
            known = row["roster_valid"]
            found[_key(row)] = {
                "hits": 0 if known else None, "kills": 0 if known else None,
                "damage": exact(0) if known else None}
    for row in rows:
        if row["metric"] == "team_damage":
            found[_key(row)]["hits"] += row["n"]
            found[_key(row)]["damage"] += exact(row["value"])
        elif row["metric"] == "team_kills":
            found[_key(row)]["kills"] += row["n"]
    for row in quality or ():
        if row["feature"] == "event" and _key(row) in found:
            facts = found[_key(row)]
            for name, column in (("input", "input_count"), ("events", "accepted_count"),
                                 ("rejected", "rejected_count")):
                facts[name] = facts.get(name, 0) + row[column]
    return found


def _session_key(row):
    return row["simulation_id"], *_key(row)


def kafka_facts(envelopes, by_session=False):
    """Distinct delivered events of each match, however often they were sent.

    With by_session the keys are (simulation_id, shard, match_id), for path B.
    """
    key_of, ids = _session_key if by_session else _key, {}
    for envelope in envelopes:
        if "event_id" in envelope:
            ids.setdefault(key_of(envelope), set()).add(envelope["event_id"])
    return {key: {"events": len(found)} for key, found in ids.items()}


def session_facts(sessions, by_session=False):
    """Facts of ledger sessions or rows of session_view.

    Keys are matches, and a match with two sessions is an error. With by_session the
    keys are (simulation_id, shard, match_id), so every replay keeps its own facts.
    """
    key_of, found = _session_key if by_session else _key, {}
    for row in sessions:
        key = key_of(row)
        if key in found:
            raise BenchmarkError("a match has several sessions, select one")
        found[key] = {"events": row["event_count"], "hits": row["hits"],
                      "kills": row["kills"], "damage": exact(row["damage"])}
    return found


def window_facts(rows):
    """Facts of each window, summed over phases, from rows of session_windows.

    Keys are (simulation_id, shard, match_id, window_index). The total of a session
    cannot tell hits [1, 1] from [2, 0], these facts can.
    """
    found = {}
    for row in rows:
        facts = found.setdefault((*_session_key(row), row["window_index"]), {
            "events": 0, "hits": 0, "kills": 0, "damage": exact(0)})
        for name in facts:
            value = row[name]
            if value is not None:  # PostgreSQL returns sums of counts as Decimal
                value = exact(value) if name == "damage" else int(value)
            facts[name] = None if None in (facts[name], value) else facts[name] + value
    return found


def ledger_window_facts(contributions):
    """The same facts from Ledger.contributions(), for sessions with a valid roster."""
    rows = []
    for row in contributions:
        metric = row["metric"]
        if metric not in ("events", "hits", "kills"):
            raise ValueError("unknown metric " + str(metric))
        rows.append({
            **{name: row[name] for name in (
                "simulation_id", "shard", "match_id", "window_index")},
            "events": 0, "hits": 0, "kills": 0, metric: row["n"],
            "damage": row["value"] if metric == "hits" else 0})
    return window_facts(rows)


def reconcile(layers):
    """Compare {layer: {match: facts}} in the given order. A session or one of its
    windows is a valid key too.

    The matches of the first layer are the expected ones. A field is compared with
    the first layer that carries it for the match. differences has (layer, match,
    field, expected, actual). It names matches, so do not publish it for real data.
    """
    if len(layers) < 2:
        raise ValueError("reconcile needs at least two layers")
    expected = next(iter(layers.values()))
    source, differences, report = {}, [], {}
    for layer, matches in layers.items():
        counts = Counter(missing=len(expected.keys() - matches.keys()),
                         extra=len(matches.keys() - expected.keys()), changed=0)
        for key in sorted(expected.keys() ^ matches.keys()):
            differences.append((layer, key, "match", key in expected, key in matches))
        for key in sorted(expected.keys() & matches.keys()):
            for name, value in matches[key].items():
                if name not in FACTS:
                    raise ValueError("unknown fact " + str(name))
                want = source.setdefault((key, name), value)
                if want != value:
                    counts["changed"] += 1
                    differences.append((layer, key, name, want, value))
        report[layer] = {"matches": len(matches), **counts, "totals": totals(matches)}
    return {"equal": not differences, "layers": report, "differences": differences}


def totals(matches):
    """Sums over matches of the fields that are known. A field nobody knows is None."""
    found = {}
    for name in FACTS:
        carried = [facts[name] for facts in matches.values() if name in facts]
        if carried:
            known = [value for value in carried if value is not None]
            found[name] = sum(known) if known else None
    return found


# Dashboard. Its pages have no match IDs, so only totals can be compared.

def gold_totals(contributions, quality):
    """The numbers of dashboard_totals, computed from Gold rows."""
    rows = [row for row in contributions if row["status"] == "available"]

    def count(metric):
        return sum(row["n"] for row in rows if row["metric"] == metric)

    return {
        "matches": count("matches"),
        "input": sum(row["input_count"] for row in quality
                     if row["feature"] == "event"),
        "hits": count("damage_histogram"), "kills": count("weapon_kills"),
        "damage_with_distance": sum(
            (exact(row["value"]) for row in rows
             if row["metric"] == "damage_by_distance"
             and row["dimension"] != "unknown"), exact(0))}


def dashboard_totals(overview_page, history_page):
    """Matches, raw events, hits, kills and damage that the two tabs show.

    A hit without coordinates has no distance, so its damage is in no point.
    """
    def count(key):
        chart = history_page.charts[key]
        return (chart.n or 0) + (chart.unknown or 0)

    return {
        "matches": overview_page.match_count,
        "input": overview_page.stats["event_indices"].value
        if overview_page.stats else 0,
        "hits": count("damage_histogram"), "kills": count("weapon_kills"),
        "damage_with_distance": sum(
            (exact(point["numerator"])
             for point in history_page.charts["damage_by_distance"].points), exact(0))}


def filtered_page(overview_page, history_page):
    """What both tabs show after one filter, to compare with f014.filtered_pages().

    matches is N of the overview and of the history. damage is None if no hit is
    left. players counts distinct accounts, missing_key participants without one.
    empty is whether every chart of both tabs says that no match is left.
    """
    chart = history_page.charts["damage_by_distance"]
    players = overview_page.stats.get("players")
    states = {item.state for page in (overview_page, history_page)
              for item in page.charts.values()}
    return {
        "matches": [overview_page.match_count, history_page.match_count],
        "damage": sum(exact(point["numerator"]) for point in chart.points)
        if chart.points else None,
        "players": players.value if players else None,
        "missing_key": players.missing if players else None,
        "empty": states == {"empty"}}
