"""Pure transformation of one match. No file access."""

import hashlib
from collections import Counter
from dataclasses import dataclass

from pipelines.normalize.bronze import bronze_path
from pipelines.normalize.contract import (
    ENVIRONMENT_DAMAGE,
    EVENT_ROLES,
    KNOWN_EVENTS,
    MAP_SIZE_CM,
    MATCH_LEVEL,
    ROLE_FEATURES,
    ROLE_OF_FEATURE,
    ROLES,
    SCHEMAS,
    UNKNOWN,
    WEAPON_CODES,
    PairError,
    lineage,
    make_row,
    source_type,
)
from pipelines.normalize.values import (
    Instant,
    integer,
    location,
    mapping,
    metres,
    number,
    parse_instant,
    parse_json,
    team,
    text,
)


_WEAPON_EVENTS = ("LogPlayerTakeDamage", "LogPlayerMakeGroggy", "LogPlayerKillV2")


@dataclass(frozen=True)
class MatchResult:
    """tables maps every Silver table to its rows. facts feeds the report."""

    tables: dict
    facts: dict


class Tally:
    """Counts for one quality row. input = accepted + rejected always holds."""

    def __init__(self):
        self.accepted = 0
        self.reasons = Counter()
        self.note = None  # reason when there is nothing to count

    @property
    def rejected(self):
        return sum(self.reasons.values())

    @property
    def input(self):
        return self.accepted + self.rejected

    def add(self, reason=None, count=1):
        if reason is None:
            self.accepted += count
        elif count:
            self.reasons[reason] += count

    def reason_text(self):
        if self.reasons:
            return ";".join(f"{k}={n}" for k, n in sorted(self.reasons.items()))
        return None if self.accepted else self.note


class Coverage:
    def __init__(self):
        self.tallies = {}

    def of(self, feature, event_type=MATCH_LEVEL):
        return self.tallies.setdefault((feature, event_type), Tally())


@dataclass(frozen=True)
class _Event:
    index: int
    type: str
    raw: dict
    at: Instant


def player_key(shard, account):
    """Pseudonym of an account within a shard. This is not anonymization."""
    data = "\0".join(("wwdm-player-v1", shard, account))
    return hashlib.sha256(data.encode("utf-8", "surrogatepass")).hexdigest()


def player_kind(account):
    """Return human, bot or unknown.

    No signal has been verified for a source schema and version yet, and the
    prefix of an account ID is not evidence, so every account is unknown. Add a
    verified signal here and change bot_rule in CONFIG with it.
    """
    return UNKNOWN


def normalize_match(match_bytes, telemetry_bytes, *, shard, match_id, snapshot_id):
    """Normalize the bytes of one pair into Silver rows.

    Raises PairError if a document has no usable structure. Anything else that
    is wrong stays visible in rejects, quality or facts.
    """
    attributes, included = _match_document(match_bytes, shard, match_id)
    telemetry = _telemetry_document(telemetry_bytes)
    return _Match(shard, match_id, snapshot_id, attributes, included).run(telemetry)


def _match_document(raw, shard, match_id):
    try:
        document = parse_json(raw)
    except ValueError:
        raise PairError("match", "invalid_json") from None
    data = mapping(mapping(document).get("data"))
    if data.get("type") != "match" or not isinstance(data.get("id"), str):
        raise PairError("match", "invalid_schema")
    if data["id"] != match_id:
        raise PairError("match", "match_id_mismatch")
    attributes = mapping(data.get("attributes"))
    if attributes.get("shardId") not in (None, shard):
        raise PairError("match", "shard_mismatch")
    included = document.get("included")
    if included is None:
        included = []
    if not isinstance(included, list):
        raise PairError("match", "invalid_schema")
    return attributes, [item for item in included if isinstance(item, dict)]


def _telemetry_document(raw):
    try:
        document = parse_json(raw)
    except ValueError:
        raise PairError("telemetry", "invalid_json") from None
    if not isinstance(document, list):
        raise PairError("telemetry", "invalid_schema")
    return document


class _Match:
    def __init__(self, shard, match_id, snapshot_id, attributes, included):
        self.shard = shard
        self.match_id = match_id
        self.base = lineage(shard, match_id, snapshot_id)
        self.attributes = attributes
        self.included = included
        self.map = text(attributes.get("mapName"))
        self.size_cm = MAP_SIZE_CM.get(self.map)
        self.tables = {name: [] for name in SCHEMAS}
        self.coverage = Coverage()
        self.accounts = {}  # account -> participant IDs
        self.roster_teams = None  # team IDs of a valid roster
        self.team_of_person = {}  # participant ID -> its only team or None
        self.hits = Counter()

    def emit(self, table, **values):
        self.tables[table].append(make_row(table, self.base, **values))

    def reject(self, index, stage, reason, kind="telemetry"):
        self.emit("rejects", event_index=index, stage=stage, reason=reason,
                  raw_path=bronze_path(kind, self.shard, self.match_id))

    def run(self, telemetry):
        kinds = self.participants()
        events = self.accept(telemetry)
        events.sort(key=lambda event: (event.at.order, event.index))
        phase = UNKNOWN
        for event in events:
            if event.type == "LogPhaseChange":
                # A marker without a usable phase still ends the old phase.
                value = integer(event.raw.get("phase"))
                phase = str(value) if value is not None and value >= 0 else UNKNOWN
            self.coverage.of("phase", event.type).add(
                "unknown_phase" if phase == UNKNOWN else None)
            self.event(event, phase)
        duration = self.match_row(events)
        self.finish(telemetry)
        match_type = text(self.attributes.get("matchType"))
        mode = text(self.attributes.get("gameMode"))
        facts = {
            "shard": self.shard,
            "match_id": self.match_id,
            "source_type": source_type(self.shard),
            "map": self.map or UNKNOWN,
            "mode": mode or UNKNOWN,
            "match_type": match_type or UNKNOWN,
            "airoyale": "airoyale" in (mode, match_type),
            "input_events": len(telemetry),
            "roster_valid": self.roster_teams is not None,
            "participants": kinds,
            "hits": {name: self.hits[name] for name in
                     ("total", "with_known_bot", "with_unknown_kind")},
            "duration": duration,
            "coverage": self.coverage.tallies,
        }
        return MatchResult(self.tables, facts)

    # Match document

    def participants(self):
        problems = set()
        people = self.resources("participant", problems)
        rosters = self.resources("roster", problems)
        if not people:
            problems.add("empty_participants")
        if not rosters:
            problems.add("empty_rosters")

        team_of_roster = {}
        for roster_id, roster in rosters.items():
            stats = mapping(mapping(roster.get("attributes")).get("stats"))
            team_of_roster[roster_id] = team(stats.get("teamId"))
        uses = Counter(team_of_roster.values())
        if uses[None]:
            problems.add("roster_without_team")
        if any(n > 1 for name, n in uses.items() if name is not None):
            problems.add("duplicate_team")

        teams_of_person = {}
        for roster_id, roster in rosters.items():
            team_id = team_of_roster[roster_id]
            if uses[team_id] > 1:
                team_id = None  # two rosters claim it
            for person_id in self.members(roster):
                if person_id not in people:
                    problems.add("roster_unknown_participant")
                    continue
                teams_of_person.setdefault(person_id, []).append(team_id)
            if team_id is not None:
                stats = mapping(mapping(roster.get("attributes")).get("stats"))
                rank = integer(stats.get("rank"))
                self.emit("teams", team_id=team_id,
                          rank=rank if rank is not None and rank > 0 else None)
        self.tables["teams"].sort(key=lambda row: int(row["team_id"]))

        stats_of = {}
        for person_id, person in people.items():
            stats = mapping(mapping(person.get("attributes")).get("stats"))
            stats_of[person_id] = stats
            account = text(stats.get("playerId"))
            if account is not None:
                self.accounts.setdefault(account, set()).add(person_id)
            count = len(teams_of_person.get(person_id, ()))
            if count == 0:
                problems.add("participant_without_roster")
            elif count > 1:
                problems.add("participant_in_many_rosters")

        kinds = Counter()
        bots = self.coverage.of("bot")
        survival = self.coverage.of("survival")
        links = self.coverage.of("player_key")
        for person_id in sorted(people):
            stats = stats_of[person_id]
            account = text(stats.get("playerId"))
            kind = player_kind(account)
            kinds[kind] += 1
            bots.add("unknown_kind" if kind == UNKNOWN else None)
            survived = number(stats.get("timeSurvived"))
            if survived is not None and survived < 0:
                survived = None
            survival.add("invalid_survival" if survived is None else None)
            key, reason = self.link(account)
            links.add(reason)
            teams = teams_of_person.get(person_id, ())
            team_id = teams[0] if len(teams) == 1 else None
            self.team_of_person[person_id] = team_id
            self.emit("participants", participant_id=person_id, player_key=key,
                      team_id=team_id, kind=kind, survival_s=survived)

        roster = self.coverage.of("roster")
        why = ",".join(sorted(problems)) or None
        roster.add(why, len(people))
        roster.note = why
        if not people:
            bots.note = survival.note = links.note = "empty_participants"
        if why is None:
            self.roster_teams = set(team_of_roster.values())
        return {kind: kinds[kind] for kind in ("human", "bot", UNKNOWN)}

    def resources(self, kind, problems):
        """Included resources by ID. Conflicting copies of an ID are dropped."""
        found = {}
        conflicts = set()
        for item in self.included:
            if item.get("type") != kind:
                continue
            item_id = text(item.get("id"))
            if item_id is None:
                problems.add(kind + "_without_id")
            elif item_id in found and found[item_id] != item:
                conflicts.add(item_id)
            else:
                found[item_id] = item
        if conflicts:
            problems.add(kind + "_conflict")
        return {k: item for k, item in found.items() if k not in conflicts}

    @staticmethod
    def members(roster):
        links = mapping(mapping(roster.get("relationships")).get("participants"))
        data = links.get("data")
        ids = {text(mapping(ref).get("id"))
               for ref in (data if isinstance(data, list) else ())}
        return sorted(ids - {None})

    def link(self, account):
        """Return (player_key, reason). A key names exactly one participant."""
        if account is None:
            return None, "missing_account"
        owners = self.accounts.get(account, ())
        if len(owners) == 1:
            return player_key(self.shard, account), None
        return None, "ambiguous_player" if owners else "player_not_in_participants"

    def match_row(self, events):
        found = {}
        marks = {}
        for name, kind in (("start", "LogMatchStart"), ("end", "LogMatchEnd")):
            found[name] = [event.at for event in events if event.type == kind]
            marks[name] = found[name][0] if len(found[name]) == 1 else None
        start, end = marks["start"], marks["end"]
        reversed_marks = bool(start and end and end.order <= start.order)
        for name in ("start", "end"):
            reason = None
            if len(found[name]) != 1:
                reason = ("multiple_" if found[name] else "missing_") + name
            elif reversed_marks:
                reason = "end_not_after_start"
            self.coverage.of(name).add(reason)
        if reversed_marks:
            start = end = None

        span = end.minus(start) if start and end else None
        given = number(self.attributes.get("duration"))
        if given is not None and given <= 0:
            given = None
        if span is not None:
            value, source, reason = span, "telemetry_start_end", "verified_start_end"
        elif given is not None:
            value, source, reason = given, "match_attributes", "start_end_unverified"
        else:
            value, source, reason = None, None, "no_valid_duration"
        self.coverage.of("duration").add(None if span is not None else reason)

        created = parse_instant(self.attributes.get("createdAt"))
        self.coverage.of("created_at").add(
            None if created else "invalid_created_at")
        self.emit(
            "matches",
            created_at=created.text if created else None,
            start_at=start.text if start else None,
            end_at=end.text if end else None,
            map=self.map,
            mode=text(self.attributes.get("gameMode")),
            duration_s=value,
            duration_source=source,
            roster_valid=self.roster_teams is not None,
        )
        return {
            "source_duration_s": given,
            "start_end_s": span,
            "delta_s": span - given if span is not None and given is not None else None,
            "duration_source": source,
            "reason": reason,
        }

    # Telemetry

    def accept(self, telemetry):
        """Split the raw array into accepted events and one reject per index."""
        accepted = []
        for index, raw in enumerate(telemetry):
            event_type = text(raw.get("_T")) if isinstance(raw, dict) else None
            label = event_type or UNKNOWN
            fields = mapping(raw)
            at = parse_instant(fields.get("_D"))
            time_reason = None
            if at is None:
                time_reason = ("missing_timestamp" if fields.get("_D") is None
                               else "invalid_timestamp")
            if not isinstance(raw, dict):
                reason = "not_an_object"
            elif event_type is None:
                reason = "missing_event_type"
            else:
                reason = time_reason
            self.coverage.of("event", label).add(reason)
            self.coverage.of("timestamp", label).add(time_reason)
            self.coverage.of("known_type", label).add(
                None if label in KNOWN_EVENTS else "unknown_event_type")
            self.roles(label, fields)
            if reason is None:
                accepted.append(_Event(index, event_type, raw, at))
            else:
                self.reject(index, "event", reason)
                self.coverage.of("phase", label).add("event_rejected")
                if label == "LogPlayerTakeDamage":
                    self.coverage.of("damage", label).add("event_rejected")
                    self.coverage.of("combat", label).add("event_rejected")
                if label in _WEAPON_EVENTS:
                    self.coverage.of("weapon", label).add("event_rejected")
                if label == "LogGameStatePeriodic":
                    self.coverage.of("zone", label).add("event_rejected")
                    self.coverage.of("zone_location_in_map", label).add(
                        "event_rejected")
        return accepted

    def roles(self, label, fields):
        declared = EVENT_ROLES.get(label, ())
        for role in ROLES:
            if role not in declared and role not in fields:
                continue
            actor = fields.get(role)
            if not isinstance(actor, dict):
                reasons = ("no_" + role,) * len(ROLE_FEATURES)
            else:
                where = location(actor.get("location"), self.size_cm)[1]
                reasons = (
                    self.team(actor)[1],
                    where,
                    self.in_map(where),
                    self.link(text(actor.get("accountId")))[1],
                )
            for name, reason in zip(ROLE_FEATURES, reasons):
                self.coverage.of(role + "_" + name, label).add(reason)

    def in_map(self, reason):
        """Reason why a location is not verified to be inside its map."""
        if reason is None and self.size_cm is None:
            return "map_bounds_unknown"
        return reason

    def team(self, actor):
        """Return (team, reason).

        A team is null if no valid roster has it or if the roster puts the
        linked participant in another team.
        """
        value = team(actor.get("teamId"))
        if value is None:
            return None, "missing_team"
        if self.roster_teams is None:
            return None, "roster_invalid"
        if value not in self.roster_teams:
            return None, "team_not_in_roster"
        owners = self.accounts.get(text(actor.get("accountId")), ())
        if len(owners) == 1 and any(
                self.team_of_person[owner] != value for owner in owners):
            return None, "team_conflict"
        return value, None

    def no_team(self, raw, role):
        """Combat reason for a role whose team is null."""
        reason = self.team(mapping(raw.get(role)))[1]
        return role + ("_team_conflict" if reason == "team_conflict"
                       else "_team_unknown")

    @staticmethod
    def self_damage(raw):
        """Same account on both sides, whatever teams the event claims.

        Equal accounts have equal player keys. Comparing accounts also covers
        players that cannot be linked to one participant.
        """
        attacker, victim = (text(mapping(raw.get(role)).get("accountId"))
                            for role in ("attacker", "victim"))
        return attacker is not None and attacker == victim

    def weapon(self, event_type, value):
        """Return the weapon_id of a source code: null if absent, else mapped."""
        code = text(value)
        if code is None:
            weapon_id, reason = None, "missing_weapon"
        elif code in WEAPON_CODES:
            weapon_id, reason = WEAPON_CODES[code], None
        else:
            weapon_id, reason = UNKNOWN, "unknown_weapon"
        self.coverage.of("weapon", event_type).add(reason)
        return weapon_id

    def actor(self, raw, role):
        """Return (team, player_key, (x, y, z)) of a role."""
        fields = mapping(raw.get(role))
        return (
            self.team(fields)[0],
            self.link(text(fields.get("accountId")))[0],
            location(fields.get("location"), self.size_cm)[0],
        )

    def event(self, event, phase):
        raw = event.raw
        combat = {}
        valid = False
        if event.type == "LogPlayerTakeDamage":
            combat, valid = self.damage(raw)
            self.emit("damage_events", event_index=event.index, **combat)
        elif event.type == "LogPlayerKillV2":
            self.kill(event.index, raw)
        elif event.type == "LogPlayerMakeGroggy":
            self.emit("knock_events", event_index=event.index,
                      attacker_key=self.actor(raw, "attacker")[1],
                      victim_key=self.actor(raw, "victim")[1],
                      weapon_id=self.weapon(event.type,
                                            raw.get("damageCauserName")))
        elif event.type == "LogPlayerRevive":
            self.emit("revive_events", event_index=event.index,
                      reviver_key=self.actor(raw, "reviver")[1],
                      victim_key=self.actor(raw, "victim")[1])
        elif event.type == "LogPlayerPosition":
            _, key, (x, y, z) = self.actor(raw, "character")
            self.emit("positions", event_index=event.index, player_key=key,
                      x_m=x, y_m=y, z_m=z)
        elif event.type in ("LogGameStatePeriodic", "LogPhaseChange"):
            self.zone(event, phase)
        self.emit("events", event_index=event.index, event_type=event.type,
                  raw_time=raw["_D"], event_at=event.at.text, phase=phase,
                  valid_for_combat=valid, **combat)

    def damage(self, raw):
        attacker_team, attacker_key, (ax, ay, _) = self.actor(raw, "attacker")
        victim_team, victim_key, (vx, vy, _) = self.actor(raw, "victim")
        amount = number(raw.get("damage"))
        if amount is not None and amount < 0:
            amount = None
        category = text(raw.get("damageTypeCategory"))
        self.coverage.of("damage", "LogPlayerTakeDamage").add(
            "invalid_damage" if amount is None else None)
        if amount is None:
            reason = "invalid_damage"
        elif amount == 0:
            reason = "zero_damage"
        elif category in ENVIRONMENT_DAMAGE:
            reason = "environment"
        elif not isinstance(raw.get("attacker"), dict):
            reason = "no_attacker"
        elif self.self_damage(raw):
            reason = "self_damage"
        elif self.roster_teams is None:
            reason = "roster_invalid"
        elif attacker_team is None:
            reason = self.no_team(raw, "attacker")
        elif victim_team is None:
            reason = self.no_team(raw, "victim")
        elif attacker_team == victim_team:
            reason = "same_team"
        else:
            reason = None
            self.count_hit(raw)
        self.coverage.of("combat", "LogPlayerTakeDamage").add(reason)
        return {
            "attacker_team": attacker_team,
            "victim_team": victim_team,
            "attacker_key": attacker_key,
            "victim_key": victim_key,
            "damage": amount,
            "damage_type": category,
            "weapon_id": self.weapon("LogPlayerTakeDamage",
                                     raw.get("damageCauserName")),
            "attacker_x_m": ax,
            "attacker_y_m": ay,
            "victim_x_m": vx,
            "victim_y_m": vy,
        }, reason is None

    def count_hit(self, raw):
        kinds = {player_kind(text(mapping(raw.get(role)).get("accountId")))
                 for role in ("attacker", "victim")}
        self.hits["total"] += 1
        if "bot" in kinds:
            self.hits["with_known_bot"] += 1
        elif UNKNOWN in kinds:
            self.hits["with_unknown_kind"] += 1

    def kill(self, index, raw):
        _, killer_key, (kx, ky, _) = self.actor(raw, "killer")
        _, victim_key, (vx, vy, _) = self.actor(raw, "victim")
        weapon = mapping(raw.get("killerDamageInfo")).get("damageCauserName")
        self.emit("kill_events", event_index=index, killer_key=killer_key,
                  victim_key=victim_key,
                  weapon_id=self.weapon("LogPlayerKillV2", weapon),
                  finisher_key=self.actor(raw, "finisher")[1],
                  killer_x_m=kx, killer_y_m=ky, victim_x_m=vx, victim_y_m=vy)

    def zone(self, event, phase):
        x = y = radius = None
        if event.type == "LogGameStatePeriodic":
            state = mapping(event.raw.get("gameState"))
            (x, y, _), reason = location(
                state.get("safetyZonePosition"), self.size_cm)
            self.coverage.of("zone_location_in_map", event.type).add(
                self.in_map(reason))
            radius = number(state.get("safetyZoneRadius"))
            if radius is None or radius < 0:
                radius = None
                reason = reason or "invalid_radius"
            else:
                radius = metres(radius)
            self.coverage.of("zone", event.type).add(reason)
        self.emit("zones", event_index=event.index, phase=phase,
                  center_x_m=x, center_y_m=y, radius_m=radius)

    def finish(self, telemetry):
        # Roles that only some events of an undeclared type carry.
        for (feature, label), tally in list(self.coverage.tallies.items()):
            role = ROLE_OF_FEATURE.get(feature)
            if role is not None:
                total = self.coverage.of("event", label).input
                tally.add("no_" + role, total - tally.input)
        for feature in ("combat", "damage"):
            self.coverage.of(feature, "LogPlayerTakeDamage").note = "no_events"

        known = sum(tally.accepted
                    for (feature, _), tally in self.coverage.tallies.items()
                    if feature == "known_type")
        summary = self.coverage.of("telemetry")
        summary.add(None, known)
        summary.add("unknown_event_type", len(telemetry) - known)
        if not telemetry:
            summary.note = "telemetry_empty"
            self.reject(None, "telemetry", "telemetry_empty")
        elif not known:
            self.reject(None, "telemetry", "telemetry_no_known_event")

        for (feature, label), tally in sorted(self.coverage.tallies.items()):
            self.emit("quality", feature=feature, event_type=label,
                      eligible=tally.accepted > 0, reason=tally.reason_text(),
                      input_count=tally.input, accepted_count=tally.accepted,
                      rejected_count=tally.rejected)
