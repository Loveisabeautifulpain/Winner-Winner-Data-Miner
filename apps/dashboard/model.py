"""Read one snapshot from PostgreSQL and compute what the two tabs show.

read_snapshot is the only function with I/O. overview and history are pure.
"""

import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal

from pipelines.normalize.contract import ROLE_OF_FEATURE
from services.serving import fetch, reading

READER_ROLE = "wwdm_reader"
UNKNOWN = "unknown"
KINDS = ("human", "bot", UNKNOWN)

# States of a chart or a number. Only OK is drawn.
OK = "ok"
EMPTY = "empty"  # no match is left after the filter
ZERO_DENOMINATOR = "zero_denominator"
MISSING = "missing"  # the snapshot lacks the information
MISSING_COORDINATES = "missing_coordinates"
RULE_NOT_RUN = "rule_not_run"
UNSUPPORTED = "unsupported_filter"  # the metric has no such dimension

OVERVIEW_CHARTS = {
    "run_complete": "Cặp hoàn tất theo run",
    "matches_by_map_mode": "Trận theo map và mode trên tổng trận",
    "events_by_type": "Event theo _T trên tổng index gốc",
    "participant_kinds": "Participant theo kind trên tổng participant",
    "feature_matches": "Trận đủ từng feature trên trận đã kiểm",
    "feature_values": "Trường có giá trị trên số dòng cần trường",
}
# key -> (title, filters that the metric can be split by)
HISTORY_CHARTS = {
    "weapon_hits": ("Tỷ trọng hit theo vũ khí (không phải tỷ lệ bắn trúng)",
                    {"weapon", "phase"}),
    "weapon_kills": ("Tỷ trọng kill theo vũ khí", {"weapon", "phase"}),
    "damage_histogram": ("Histogram damage của hit hợp lệ", {"phase"}),
    "damage_by_distance": ("Damage trung bình mỗi hit theo cự ly",
                           {"weapon", "phase"}),
    "first_hit_distance": ("Khoảng cách hit đầu episode", set()),
    "combat_density": ("Hit đối địch mỗi phút quan sát", {"phase"}),
    "hit_kinds": ("Hit theo kind đã biết", {"phase", "kind"}),
    "survival": ("Histogram thời gian sống", {"kind"}),
    "kill_location": ("Vị trí killer tại kill", {"phase"}),
    "death_location": ("Vị trí victim tại kill", {"phase"}),
    "third_party": ("Third-party", set()),
}
RULE_CHARTS = ("first_hit_distance", "third_party")
HISTORY_METRICS = (
    "matches", "survival", "combat_hits", "combat_kills", "combat_density",
    "weapon_hits", "weapon_kills", "damage_histogram", "damage_by_distance",
    "hits_by_kind", "kill_location", "death_location", *RULE_CHARTS)

# bins_v1 of pipelines/spark/contract.py, which needs PySpark to be imported.
BINS_VERSION = "bins_v1"
SURVIVAL_EDGES_S = (0, 60, 300, 600, 900, 1200, 1500, 1800)
CELL_M = 100


@dataclass(frozen=True)
class Filters:
    """None means all. Dates are inclusive UTC days."""

    source: str = None
    map: str = None
    mode: str = None
    date_from: date = None
    date_to: date = None
    weapon: str = None  # history only, like phase and kind
    phase: str = None
    kind: str = None


@dataclass(frozen=True)
class Snapshot:
    """Rows of one generation. They have match and player keys: never show them."""

    current: dict
    contributions: tuple = field(default=(), repr=False)
    overview: tuple = field(default=(), repr=False)
    runs: tuple = field(default=(), repr=False)
    participants: tuple = field(default=(), repr=False)
    quality: tuple = field(default=(), repr=False)
    failures: tuple = field(default=(), repr=False)
    pending: tuple = field(default=(), repr=False)

    @property
    def matches(self):
        """One row for each covered match."""
        return [row for row in self.contributions if row["metric"] == "matches"]


@dataclass(frozen=True)
class Stat:
    """A single number. missing counts the matches or rows that it lacks."""

    title: str
    value: int
    state: str = OK
    missing: int = 0  # None: not known how many
    note: str = ""


@dataclass(frozen=True)
class Chart:
    """points are dicts without IDs. value is None if its denominator is 0.

    match_count is N, the distinct matches after every filter. n counts usable
    observations, unknown those of the same matches without the needed field, and
    missing_rate is unknown / (n + unknown). They are None where they do not apply.
    """

    key: str
    title: str
    state: str
    match_count: int
    points: tuple = ()
    n: int = None
    unknown: int = None
    missing_rate: float = None
    excluded: dict = field(default_factory=dict)  # reason -> count
    note: str = ""


@dataclass(frozen=True)
class Page:
    provenance: dict
    match_count: int
    removed: dict  # filter -> matches that it removed, in this order
    excluded: dict  # reason -> matches of the page that some metrics cannot use
    charts: dict
    stats: dict = field(default_factory=dict)


# Reading

def read_snapshot(conn):
    """Snapshot of the active generation, in one transaction as wwdm_reader."""
    with reading(conn):
        conn.execute("SET LOCAL ROLE " + READER_ROLE)
        current, = fetch(conn, "current_snapshot")
        if current["snapshot_id"] is None:
            return Snapshot(current)
        return Snapshot(
            current,
            contributions=tuple(row for metric in HISTORY_METRICS
                                for row in fetch(conn, "historical", metric=metric)),
            overview=tuple(fetch(conn, "overview")),
            runs=tuple(fetch(conn, "overview_runs")),
            participants=tuple(fetch(conn, "overview_participants")),
            quality=tuple(fetch(conn, "overview_quality")),
            failures=tuple(fetch(conn, "overview_failures")),
            pending=tuple(fetch(conn, "pending")))


def options(data):
    """Values that each filter can take in the snapshot."""
    matches = data.matches
    values = {name: sorted({row[column] for row in matches}) for name, column in (
        ("source", "source_type"), ("map", "map"), ("mode", "mode"))}
    values["weapon"] = sorted({
        row["dimension"] for row in data.contributions
        if row["metric"] in ("weapon_hits", "weapon_kills")} - {UNKNOWN})
    values["phase"] = sorted({row["phase"] for row in data.contributions} - {"*"},
                             key=phase_order)
    values["kind"] = list(KINDS)
    return values


# Filters

def _steps(filters):
    """[(filter, test of a row)] of the filters that both tabs have."""
    steps = [
        (name, lambda row, column=column, wanted=getattr(filters, name):
            row[column] == wanted)
        for name, column in (("source", "source_type"), ("map", "map"),
                             ("mode", "mode"))
        if getattr(filters, name) is not None]
    first, last = filters.date_from, filters.date_to
    if first is not None or last is not None:
        steps.append(("date", lambda row: row["match_date"] is not None
                      and (first is None or row["match_date"] >= first)
                      and (last is None or row["match_date"] <= last)))
    return steps


def _keep(rows, steps):
    return [row for row in rows if all(test(row) for _, test in steps)]


def _history_steps(data, filters):
    """Matches in which the phase, the weapon or the kind was observed."""
    phase = filters.phase
    facts = [row for row in data.contributions if row["status"] == "available"
             and phase in (None, row["phase"])]
    steps = []
    if phase is not None:
        steps.append(("phase", {_match(row) for row in facts}))
    if filters.weapon is not None:
        steps.append(("weapon", {
            _match(row) for row in facts
            if row["metric"] in ("weapon_hits", "weapon_kills")
            and row["dimension"] == filters.weapon}))
    if filters.kind is not None:
        steps.append(("kind", {
            _match(row) for row in facts if row["metric"] == "hits_by_kind"
            and row["dimension"] == filters.kind} | {
            _match(row) for row in data.participants
            if _kind(row) == filters.kind}))
    return [(name, lambda row, keys=keys: _match(row) in keys)
            for name, keys in steps]


def _cohort(data, steps):
    """The matches that pass every step, and how many each step removed."""
    rows, removed = data.matches, {}
    for name, test in steps:
        kept = [row for row in rows if test(row)]
        removed[name] = len(rows) - len(kept)
        rows = kept
    return rows, removed


def _match(row):
    return row["shard"], row["match_id"]


def _kind(row):
    return row["kind"] if row["kind"] in KINDS else UNKNOWN


# Numbers

def ratio(part, whole):
    """float, or None for a missing part or a denominator that is 0 or missing."""
    if part is None or not whole:
        return None
    return float(Decimal(part) / Decimal(whole))


def _add(values):
    """Sum of the known values. None if there is none, which is not 0."""
    known = [value for value in values if value is not None]
    return sum(known) if known else None


def bin_order(label):
    """Sort key of "[a,b)" labels."""
    found = re.match(r"\[([0-9.]+),", label)
    return (0, float(found[1]), label) if found else (1, 0.0, label)


def phase_order(phase):
    return (0, float(phase), phase) if phase.isdecimal() else (1, 0.0, phase)


def _measured(points, n, unknown=0, *, drawn=None, lacking=ZERO_DENOMINATOR, **more):
    """Fields of a chart. lacking is its state if only unknown observations exist."""
    if n if drawn is None else drawn:
        state = OK
    else:
        state = lacking if unknown else ZERO_DENOMINATOR
    return {"state": state, "points": tuple(points) if state == OK else (), "n": n,
            "unknown": unknown, "missing_rate": ratio(unknown, (n or 0) + unknown),
            **more}


def _positive(counts):
    return {name: n for name, n in counts.items() if n}


# Pages

def _provenance(data, matches):
    keys = {_match(row) for row in matches}
    dates = [row["match_date"] for row in matches if row["match_date"] is not None]
    return {
        **{name: data.current[name] for name in (
            "snapshot_id", "metric_version", "definition", "batch_id", "generation",
            "published_at")},
        "bins_version": BINS_VERSION,
        "sources": dict(Counter(row["source_type"] for row in matches)),
        "latest_match_date": max(dates, default=None),
        # Matches of the page whose newest revision is not in the snapshot.
        "pending": dict(Counter(row["pending_status"] or UNKNOWN
                                for row in data.pending if _match(row) in keys)),
        # Whole snapshot: a match that failed has no map, mode or date.
        "failed": dict(Counter(f"{row['stage']}: {row['reason']}"
                               for row in data.failures)),
    }


def _page(data, matches, removed, charts, stats=None):
    invalid = sum(not row["roster_valid"] for row in matches)
    return Page(_provenance(data, matches), len(matches), removed,
                _positive({"roster_invalid": invalid}), charts, stats or {})


def _empty(data, removed):
    if data.current["snapshot_id"] is None:
        return {"state": EMPTY, "note": "Chưa có snapshot nào được công bố."}
    reasons = ", ".join(f"{name} loại {n} trận" for name, n in removed.items() if n)
    return {"state": EMPTY, "note": "Chưa có cặp nào sau lọc" + (
        f": {reasons}." if reasons else ".")}


def overview(data, filters=Filters()):
    """Page of Data Overview. weapon, phase and kind are ignored."""
    steps = _steps(filters)
    matches, removed = _cohort(data, steps)
    stats = {}
    if matches:
        people = _keep(data.participants, steps)
        quality = _keep(data.quality, steps)
        stats = _stats(matches, _keep(data.overview, steps), people, quality)
        results = {
            "run_complete": _runs(_keep(data.runs, steps)),
            "matches_by_map_mode": _map_modes(matches),
            "events_by_type": _events(quality),
            "participant_kinds": _participants(people),
            **_features(quality)}
    else:
        results = dict.fromkeys(OVERVIEW_CHARTS, _empty(data, removed))
    charts = {key: Chart(key, title, match_count=len(matches), **results[key])
              for key, title in OVERVIEW_CHARTS.items()}
    return _page(data, matches, removed, charts, stats)


def history(data, filters=Filters()):
    """Page of Historical Analytics.

    weapon, phase and kind select the matches in which they were observed. Every
    chart then uses these matches for N, n, unknown and denominators. A chart shows
    only the selected weapon, phase or kind, or is UNSUPPORTED if its metric cannot
    be split that way. Shares of a weapon still divide by all known weapons.
    """
    matches, removed = _cohort(
        data, _steps(filters) + _history_steps(data, filters))
    keys = {_match(row) for row in matches}
    facts = _Facts(data.contributions, keys, filters.phase)
    people = [row for row in data.participants if _match(row) in keys]
    charts = {}
    for key, (title, splits) in HISTORY_CHARTS.items():
        blocked = [name for name in ("weapon", "phase", "kind")
                   if getattr(filters, name) is not None and name not in splits]
        if not matches:
            result = _empty(data, removed)
        elif key in RULE_CHARTS:
            reasons = {row["reason"] for row in data.contributions
                       if row["metric"] == key and row["reason"]}
            result = {"state": RULE_NOT_RUN, "note": "Cần rule episode của TASK-013: "
                      + ", ".join(sorted(reasons) or [RULE_NOT_RUN])}
        elif blocked:
            result = {"state": UNSUPPORTED, "note": "Chỉ số này không tách được theo "
                      + ", ".join(blocked) + ". Bỏ lọc đó để xem."}
        else:
            result = _HISTORY[key](facts, filters, people)
        charts[key] = Chart(key, title, match_count=len(matches), **result)
    return _page(data, matches, removed, charts)


# Data Overview

def _stats(matches, cohorts, people, quality):
    events = [row for row in quality if row["feature"] == "event"]
    lacking = len(matches) - len({_match(row) for row in events})
    keyed = {(row["shard"], row["player_key"]) for row in people
             if row["player_key"] is not None}
    keyless = sum(row["player_key"] is None for row in people)
    sizes = _add(row["source_bytes"] for row in cohorts)
    unsized = _without_size(cohorts)
    return {
        "matches": Stat("Trận distinct", len(matches)),
        "event_indices": Stat(
            "Index gốc", _add(row["input_count"] for row in events),
            MISSING if lacking else OK, lacking, "số trận không có số đếm event"),
        "source_bytes": Stat(
            "Byte file duy nhất", sizes, OK if unsized == 0 else MISSING, unsized,
            "số trận thiếu kích thước" if unsized is not None
            else "không xác định được số trận thiếu kích thước"),
        "players": Stat(
            "Người chơi distinct", len(keyed) if keyed else None,
            OK if keyed else MISSING, keyless,
            "participant thiếu khóa, không tính vào người chơi"),
    }


def _without_size(cohorts):
    """Matches without source_bytes, or None if the view does not tell."""
    missing = 0
    for row in cohorts:
        known = row.get("source_bytes_count")
        if row["source_bytes"] is None:
            known = 0
        elif known is None and row["match_count"] == 1:
            known = 1
        if known is None:
            return None
        missing += row["match_count"] - known
    return missing


def _runs(rows):
    runs = {}
    for row in rows:
        if row["run_id"] is None:
            return {"state": MISSING, "note": "Snapshot chưa liên kết kết quả run: "
                    + row["reason"]}
        point = runs.setdefault(row["run_id"], {
            "label": row["run_id"], "value": 0,
            "uncovered": row["uncovered_complete_count"]})
        point["value"] += row["complete_count"]
    if not runs:
        return {"state": MISSING, "note": "Không có thông tin run."}
    points = tuple(runs[name] for name in sorted(runs))
    note = "Mỗi trận đếm một lần trong từng run. Không cộng các run thành số trận."
    outside = sum(point["uncovered"] for point in points)
    if outside:
        note += (f" {outside} cặp hoàn tất nằm ngoài snapshot, không có map hay mode "
                 "nên không vào cột nào.")
    return {"state": OK, "points": points, "note": note,
            "n": sum(point["value"] for point in points)}


def _share_points(counts, total, order=None):
    names = sorted(counts, key=order or (lambda name: (-counts[name], name)))
    return [{"label": name, "numerator": counts[name], "denominator": total,
             "value": ratio(counts[name], total)} for name in names]


def _map_modes(matches):
    counts = Counter(f"{row['map']} · {row['mode']}" for row in matches)
    unknown = sum(UNKNOWN in (row["map"], row["mode"]) for row in matches)
    return _measured(_share_points(counts, len(matches)), len(matches) - unknown,
                     unknown, drawn=True)


def _events(quality):
    rows = [row for row in quality if row["feature"] == "event"]
    if not rows:
        return {"state": MISSING, "note": "Snapshot không có số đếm event."}
    counts = Counter()
    for row in rows:
        counts[row["event_type"]] += row["input_count"]
    total = sum(counts.values())
    unknown = sum(row["rejected_count"] for row in quality
                  if row["feature"] == "known_type")
    return _measured(
        _share_points(_positive(counts), total), total - unknown, unknown,
        drawn=total > 0, excluded=_reasons(rows),
        note="unknown là event có _T chưa nhận dạng. Các index bị loại vẫn nằm trong "
             "tổng.")


def _reasons(rows):
    """{reason: count} of rejected rows. Silver writes them as "a=1;b=2"."""
    found = Counter()
    for row in rows:
        if not row["rejected_count"]:
            continue
        parts = [part.rpartition("=") for part in (row["reason"] or "").split(";")]
        if all(name and count.isdecimal() for name, _, count in parts):
            for name, _, count in parts:
                found[name] += int(count)
        else:
            found[row["reason"] or "rejected"] += row["rejected_count"]
    return dict(sorted(found.items()))


def _participants(people):
    points = []
    for kind in KINDS:
        rows = [row for row in people if _kind(row) == kind]
        if rows:
            points.append({
                "label": kind, "numerator": len(rows), "denominator": len(people),
                "value": ratio(len(rows), len(people)),
                "players": len({(row["shard"], row["player_key"]) for row in rows
                                if row["player_key"] is not None}),
                "missing_key": sum(row["player_key"] is None for row in rows)})
    unknown = sum(_kind(row) == UNKNOWN for row in people)
    return _measured(points, len(people) - unknown, unknown, drawn=bool(people))


def _features(quality):
    """Charts feature_matches and feature_values, by feature and event type.

    A match in which no event of a type has a role has no row for that role. Its
    events still needed the field, so they count as rows without a value, with the
    reason that Silver uses for them within a match.

    Every point has its own denominator, so missing, missing_rate and reasons are in
    the points. A sum over features would count the same event many times.
    """
    if not quality:
        lacking = {"state": MISSING, "note": "Snapshot không có dữ liệu quality."}
        return {"feature_matches": lacking, "feature_values": lacking}
    events, found = {}, {}
    for row in quality:
        found.setdefault((row["feature"], row["event_type"]), {})[_match(row)] = row
        if row["feature"] == "event":
            events.setdefault(row["event_type"], {})[_match(row)] = row["input_count"]
    matches, values = [], []
    for (feature, event_type), rows in sorted(found.items()):
        if feature in ROLE_OF_FEATURE:
            for key, count in events.get(event_type, {}).items():
                rows.setdefault(key, {
                    "eligible": False, "accepted_count": 0, "input_count": count,
                    "rejected_count": count,
                    "reason": f"no_{ROLE_OF_FEATURE[feature]}={count}" if count
                    else "no_events"})
        rows = rows.values()
        label = f"{feature} · {event_type}"
        unusable = [row for row in rows if not row["eligible"]]
        matches.append(_quality_point(
            label, len(rows) - len(unusable), len(rows), len(unusable),
            Counter(name for row in unusable
                    for name in _reasons([row]) or [row["reason"] or UNKNOWN])))
        values.append(_quality_point(
            label, sum(row["accepted_count"] for row in rows),
            sum(row["input_count"] for row in rows),
            sum(row["rejected_count"] for row in rows), _reasons(rows)))
    note = "Mỗi dòng có mẫu số riêng."
    return {key: {"state": OK if any(point["value"] is not None for point in points)
                  else ZERO_DENOMINATOR, "points": tuple(points), "note": note + more}
            for key, points, more in (
                ("feature_matches", matches,
                 " Lý do đếm theo trận, một trận có thể có nhiều lý do."),
                ("feature_values", values, ""))}


def _quality_point(label, part, whole, missing, reasons):
    return {"label": label, "numerator": part, "denominator": whole,
            "value": ratio(part, whole), "missing": missing,
            "missing_rate": ratio(missing, whole),
            "reasons": "; ".join(f"{name}={n}" for name, n in sorted(reasons.items()))}


# Historical Analytics

class _Facts:
    """Available contributions of the cohort, only of the phase if there is one."""

    def __init__(self, rows, keys, phase):
        self._rows = {}
        for row in rows:
            if row["status"] == "available" and phase in (None, row["phase"]) \
                    and _match(row) in keys:
                self._rows.setdefault(row["metric"], []).append(row)

    def rows(self, metric):
        return self._rows.get(metric, [])

    def counts(self, metric):
        """{dimension: n}"""
        found = Counter()
        for row in self.rows(metric):
            found[row["dimension"]] += row["n"]
        return found

    def excluded(self, metric):
        """Hits or kills that no share uses: combat_hits or combat_kills."""
        counts = self.counts(metric)
        return _positive({name: counts[name] for name in ("excluded", "missing")})


def _known(counts):
    return {name: n for name, n in counts.items() if name != UNKNOWN}


def _weapons(metric, combat):
    def compute(facts, filters, people):
        counts = facts.counts(metric)
        known = _known(counts)
        total = sum(known.values())
        shown = known
        if filters.weapon is not None:  # 0 if the match has it in the other metric
            shown = {filters.weapon: known.get(filters.weapon, 0)}
        return _measured(_share_points(shown, total), total, counts[UNKNOWN],
                         excluded=facts.excluded(combat))
    return compute


def _histogram(counts, **more):
    known = _known(counts)
    total = sum(known.values())
    points = [{"label": label, "numerator": known[label], "denominator": total,
               "share": ratio(known[label], total), "value": known[label]}
              for label in sorted(known, key=bin_order)]
    return _measured(points, total, counts[UNKNOWN],
                     note=f"Biên [a,b) theo {BINS_VERSION}.", **more)


def _damage_histogram(facts, filters, people):
    return _histogram(facts.counts("damage_histogram"),
                      excluded=facts.excluded("combat_hits"))


def _survival(facts, filters, people):
    if filters.kind is None:
        return _histogram(facts.counts("survival"))
    return _histogram(Counter(_survival_bin(row["survival_s"]) for row in people
                              if _kind(row) == filters.kind))


def _survival_bin(seconds):
    if seconds is None:
        return UNKNOWN
    for low, high in zip(SURVIVAL_EDGES_S, SURVIVAL_EDGES_S[1:]):
        if seconds < high:
            return f"[{low},{high})"
    return f"[{SURVIVAL_EDGES_S[-1]},inf)"


def _damage_by_distance(facts, filters, people):
    if filters.weapon is None:
        rows = [(row["dimension"], row) for row in facts.rows("damage_by_distance")]
    else:
        rows = [(row["subdimension"], row) for row in facts.rows("weapon_hits")
                if row["dimension"] == filters.weapon]
    hits, damage = Counter(), {}
    for label, row in rows:
        label = UNKNOWN if label == "*" else label  # a total has no distance
        hits[label] += row["n"]
        damage.setdefault(label, []).append(row["value"])
    known = _known(hits)
    points = []
    for label in sorted(known, key=bin_order):
        total = _add(damage[label])
        points.append({
            "label": label, "numerator": None if total is None else float(total),
            "denominator": known[label], "value": ratio(total, known[label])})
    return _measured(points, sum(known.values()), hits[UNKNOWN],
                     lacking=MISSING_COORDINATES,
                     excluded=facts.excluded("combat_hits"),
                     note=f"Khoảng cách phẳng attacker–victim, mét, {BINS_VERSION}.")


def _density(facts, filters, people):
    groups, unknown = {}, 0
    for row in facts.rows("combat_density"):
        if not row["roster_valid"]:
            continue
        if row["dimension"] != "observed":
            unknown += row["n"]
            continue
        group = groups.setdefault((row["map"], row["mode"], row["phase"]), {
            "hits": 0, "seconds": Decimal(0), "matches": set()})
        group["hits"] += row["n"]
        if row["value"]:
            group["seconds"] += row["value"]
            group["matches"].add(_match(row))
    kinds = Counter()
    for row in facts.rows("hits_by_kind"):
        kinds[row["map"], row["mode"], row["phase"], row["dimension"]] += row["n"]
    points = []
    for key in sorted(groups, key=lambda key: (key[:2], phase_order(key[2]))):
        group, bots = groups[key], kinds[(*key, "bot")]
        points.append({
            "label": key[2], "group": f"{key[0]} · {key[1]}",
            "numerator": group["hits"], "denominator": float(group["seconds"]) / 60,
            "value": ratio(group["hits"] * 60, group["seconds"]),
            "match_count": len(group["matches"]),
            "bot_share": ratio(bots, bots + kinds[(*key, "human")])})
    return _measured(
        points, sum(group["hits"] for group in groups.values()), unknown,
        drawn=any(point["value"] is not None for point in points),
        excluded=facts.excluded("combat_hits"),
        note="Mẫu số là phút trận có quan sát. unknown là hit ngoài khoảng Start–End. "
             "bot_share chỉ tính hit đã biết kind.")


def _hit_kinds(facts, filters, people):
    counts = facts.counts("hits_by_kind")
    known = _known(counts)
    total = sum(known.values())
    shown = known
    if filters.kind == UNKNOWN:
        shown = {}  # it has no share, only the count in unknown
    elif filters.kind is not None:
        shown = {filters.kind: known.get(filters.kind, 0)}
    return _measured(
        _share_points(shown, total), total, counts[UNKNOWN],
        drawn=bool(shown) and total > 0,
        excluded=facts.excluded("combat_hits"),
        note="bot khi một trong hai phía là bot, human khi cả hai là human.")


def _locations(metric):
    def compute(facts, filters, people):
        cells, unknown = Counter(), 0
        for row in facts.rows(metric):
            if row["dimension"] == UNKNOWN:
                unknown += row["n"]
            else:
                x, y = row["dimension"].split(":")
                cells[row["map"], int(x), int(y)] += row["n"]
        points = [{"label": f"{x}:{y}", "map": name, "x": x, "y": y, "value": n}
                  for (name, x, y), n in sorted(cells.items())]
        return _measured(
            points, sum(cells.values()), unknown, lacking=MISSING_COORDINATES,
            note=f"Ô {CELL_M} m theo {BINS_VERSION}, tách từng map. Ô trống là không "
                 "có kill, chưa chuẩn hóa theo exposure.")
    return compute


_HISTORY = {
    "weapon_hits": _weapons("weapon_hits", "combat_hits"),
    "weapon_kills": _weapons("weapon_kills", "combat_kills"),
    "damage_histogram": _damage_histogram,
    "damage_by_distance": _damage_by_distance,
    "combat_density": _density,
    "hit_kinds": _hit_kinds,
    "survival": _survival,
    "kill_location": _locations("kill_location"),
    "death_location": _locations("death_location"),
}
