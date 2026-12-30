"""Data of the area Live Tournament Analytics (TASK-012). No Streamlit here.

A session is identified by its key (simulation_id, shard, match_id).

load_live(conn, key=None) -> (sessions, Detail or None)
    Rows of session_view, and the session with that key. One transaction.
Poller(open_connection, clock).poll(key=None) -> Poll
    The same with a new connection, which the poller closes. If that fails, the last
    state of the same key comes back with stale=True and the time it was read. A key
    that was never read has detail None, never the detail of another session.
view_session(detail, team_id=None, phase=None) -> SessionView
    Rows after the filters. Places are those of the whole leaderboard.
compare(detail, team_id=None, phase=None) -> [dict]
    Per metric: current, baseline, difference, n, reason. baseline and difference are
    None whenever reason is set.

Numbers come from the serving views. Nothing here fills a missing value with 0.
"""

from dataclasses import dataclass
from datetime import datetime, timezone

from apps.dashboard.database import FAILURES, failure_code, open_reader
from services.serving import fetch, reading

KEY = ("simulation_id", "shard", "match_id")
_RATE = "window_hits_per_minute"
# metric, column of the baseline, column of the difference
_METRICS = (
    ("hits", "baseline_hits", "hits_delta"),
    ("kills", "baseline_kills", "kills_delta"),
    ("damage", "baseline_damage", "damage_delta"),
    (_RATE, "baseline_" + _RATE, _RATE + "_delta"),
)


@dataclass(frozen=True)
class Detail:
    """One session. All rows were read in the same transaction."""

    session: dict
    teams: tuple = ()
    feed: tuple = ()
    windows: tuple = ()


@dataclass(frozen=True)
class Poll:
    sessions: tuple = ()
    detail: Detail = None
    stale: bool = False
    read_at: datetime = None  # of detail, or of sessions without a detail
    error: str = None


@dataclass(frozen=True)
class SessionView:
    teams: tuple
    feed: tuple
    windows: tuple


def session_key(row):
    return tuple(row[name] for name in KEY)


def load_live(conn, key=None):
    with reading(conn):
        sessions = tuple(fetch(conn, "session_view"))
        session = next((row for row in sessions if session_key(row) == key), None)
        if session is None:
            return sessions, None
        only = dict(zip(KEY, key))
        return sessions, Detail(session, *(
            tuple(fetch(conn, view, **only))
            for view in ("session_teams", "session_feed", "session_windows")))


class Poller:
    def __init__(self, open_connection=open_reader,
                 clock=lambda: datetime.now(timezone.utc)):
        self._open = open_connection
        self._clock = clock
        self._sessions = ()
        self._sessions_at = None
        self._details = {}  # key -> (Detail, time)

    def poll(self, key=None):
        try:
            conn = self._open()
            try:
                sessions, detail = load_live(conn, key)
            finally:
                conn.close()
        except FAILURES as error:
            detail, read_at = self._details.get(key, (None, self._sessions_at))
            return Poll(self._sessions, detail, True, read_at, failure_code(error))
        now = self._clock()
        self._sessions, self._sessions_at = sessions, now
        if detail is None:
            self._details.pop(key, None)
        else:
            self._details[key] = detail, now
        return Poll(sessions, detail, False, now)


def is_waiting(session):
    return not session["event_count"]


def source_label(session):
    """What is replayed. No session is an official live feed."""
    if session["source_type"] == "steam":
        return "MÔ PHỎNG · phát lại trận Steam, không phải trận giải"
    if session["source_type"] == "tournament" and session["tournament_id"]:
        return (f"MÔ PHỎNG · phát lại trận của giải {session['tournament_id']}, "
                "không phải live chính thức")
    return "MÔ PHỎNG · chưa xác minh được nguồn trận"


def phases_of(detail):
    """Phases of the session in the order they were seen."""
    return list(dict.fromkeys(row["phase"] for row in detail.windows))


def view_session(detail, team_id=None, phase=None):
    """Windows have no team, so a team only limits the leaderboard and the feed."""
    return SessionView(
        teams=tuple(row for row in detail.teams
                    if team_id in (None, row["team_id"])),
        feed=tuple(row for row in detail.feed
                   if team_id in (None, row["killer_team"], row["victim_team"])
                   and phase in (None, row["phase"])),
        windows=tuple(row for row in detail.windows
                      if phase in (None, row["phase"])))


def compare(detail, team_id=None, phase=None):
    session = detail.session
    if team_id is not None:
        # A team_id only has a meaning inside one match, and the serving layer has no
        # verified organization_key. So no past match belongs to this team.
        team = next((row for row in detail.teams if row["team_id"] == team_id), {})
        return [_compared(metric, team.get(metric), None, None, 0,
                          "identity_unverified") for metric, _, _ in _METRICS]
    reason = session["baseline_reason"]
    if reason is None and phase not in (None, session["phase"]):
        reason = "phase_not_current"  # the baseline is at the current second
    rows = []
    for metric, baseline, difference in _METRICS:
        why, n = reason, session["baseline_n"]
        if metric == _RATE:
            n = session["baseline_window_n"]
            if why is None and session[metric] is None:
                why = "window_empty"
            elif why is None and session[baseline] is None:
                why = "insufficient_window_sample"
        rows.append(_compared(metric, session[metric], session[baseline],
                              session[difference], n, why))
    return rows


def _compared(metric, current, baseline, difference, n, reason):
    hidden = reason is not None
    return {"metric": metric, "current": current,
            "baseline": None if hidden else baseline,
            "difference": None if hidden else difference, "n": n, "reason": reason}
