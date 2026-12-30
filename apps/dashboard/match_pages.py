"""Streamlit pages of TASK-012: render_tournament() and render_live().

Each one draws a whole area and can be mounted in another app. Widget keys start
with tournament_ or live_.
"""

from datetime import date, datetime
from decimal import Decimal

import plotly.graph_objects as go
import streamlit as st

from apps.dashboard import live, tournament
from apps.dashboard.database import FAILURES, failure_code, open_reader

ALL = "Tất cả"
MISSING = "thiếu dữ liệu"
DEFAULT_POLL_S = 5

REASONS = {
    "disconnected": "Mất kết nối PostgreSQL.",
    "not_configured": "Chưa cấu hình WWDM_PG_DSN.",
    "query_failed": "Không đọc được view của lớp serving.",
    "no_snapshot": "Chưa có snapshot nào được công bố.",
    "no_verified_link": "Không có trận nào có liên kết giải đã xác minh.",
    "no_match": "Không có trận nào khớp bộ lọc.",
    "ranked_unverified": "Lớp serving chưa có trường xác minh Ranked.",
    "weapon_without_team": "Số liệu vũ khí không tách được theo đội.",
    "missing_sample": "Một phía không có trận đủ điều kiện.",
    "no_known_kills": "Không có kill biết vũ khí.",
    "cohort_unknown": "Chưa biết map hoặc mode.",
    "roster_invalid": "Roster không hợp lệ.",
    "start_unverified": "Chưa xác minh được mốc Start.",
    "no_cutoff": "Phiên không có snapshot lịch sử làm mốc.",
    "definition_mismatch": "Định nghĩa chỉ số khác với lịch sử.",
    "phase_unknown": "Chưa xác định được phase.",
    "phase_not_current": "Baseline chỉ có tại phase hiện tại.",
    "insufficient_sample": "Thiếu mẫu, N dưới ngưỡng.",
    "insufficient_window_sample": "Thiếu mẫu cho cửa sổ, N dưới ngưỡng.",
    "window_empty": "Cửa sổ vừa bắt đầu, chưa có thời lượng.",
    "identity_unverified": "Chưa có organization_key đã xác minh của đội.",
    "died_twice": "Có người tái xuất, chưa xác minh được luật hồi sinh.",
    "revival_rule_unknown": "Chưa biết luật hồi sinh.",
    "unlinked_participant": "Có người chơi thiếu khóa.",
    "unlinked_victim": "Có nạn nhân không nối được với roster.",
}
_STATUS = {"open": "đang phát", "complete": "đã phát xong",
           "incomplete": "không đầy đủ"}
_METRICS = {"hits": "Hit", "kills": "Kill", "damage": "Damage",
            "window_hits_per_minute": "Hit/phút trong cửa sổ",
            "kills_per_match": "Kill/trận", "damage_per_match": "Damage/trận",
            "kill_share": "Tỷ trọng kill"}
_FIELDS = {"map": "map", "mode": "mode", "match_date": "ngày", "roster": "roster",
           "rank": "rank"}


# Text

def reason_text(code):
    return REASONS.get(code, str(code))


def show(value):
    """Text of a cell. A missing value never looks like 0."""
    if value is None:
        return MISSING
    if isinstance(value, bool):
        return "có" if value else "không"
    if isinstance(value, (Decimal, float)):
        return f"{value:.3f}".rstrip("0").rstrip(".")
    if isinstance(value, datetime):
        return value.isoformat(sep=" ", timespec="seconds")
    return str(value)


def show_clock(seconds):
    if seconds is None:
        return MISSING
    minutes, rest = divmod(int(seconds), 60)
    return f"{minutes}:{rest:02d}"


def _rate(count, total, rate):
    return MISSING if rate is None else f"{count}/{total} = {show(rate)}"


def _team(team_id):
    return "không ghi công" if team_id is None else "Đội " + team_id


# Elements

def _table(rows, columns):
    """columns maps a title to a function of the row."""
    st.dataframe({title: [show(cell(row)) for row in rows]
                  for title, cell in columns.items()},
                 hide_index=True, use_container_width=True)


def _columns(**titles):
    return {title: lambda row, name=name: row[name] for name, title in titles.items()}


def _select(label, options, key, format_func=str):
    """A selectbox that keeps its choice when a poll changes the options."""
    if key in st.session_state:
        if st.session_state[key] in options:
            st.session_state[key] = st.session_state[key]
        else:
            del st.session_state[key]
    chosen = st.selectbox(label, options, key=key, format_func=format_func)
    return None if chosen == ALL else chosen


def _section(section, columns):
    if section.reason is not None:
        st.info(reason_text(section.reason))
    else:
        _table(section.rows, columns)


def weapon_figure(rows):
    """Kill share of the known weapons, one trace per tournament.

    The page only draws one tournament, because rows do not keep map and mode.
    """
    figure = go.Figure()
    for tournament_id in dict.fromkeys(row["tournament_id"] for row in rows):
        known = [row for row in rows if row["tournament_id"] == tournament_id
                 and row["kill_share"] is not None]
        if known:
            figure.add_bar(name=tournament_id, x=[row["weapon_id"] for row in known],
                           y=[float(row["kill_share"]) for row in known])
    figure.update_layout(xaxis_title="Vũ khí", yaxis_title="Tỷ trọng kill",
                         barmode="group")
    return figure


def window_figure(rows, metric):
    """hits, kills or damage of each window of 60 s, one trace per phase."""
    figure = go.Figure()
    for phase in dict.fromkeys(row["phase"] for row in rows):
        known = [row for row in rows
                 if row["phase"] == phase and row[metric] is not None]
        if known:
            figure.add_bar(name="Phase " + phase,
                           x=[row["window_start_s"] for row in known],
                           y=[float(row[metric]) for row in known])
    figure.update_layout(xaxis_title="Giây từ Start", yaxis_title=_METRICS[metric],
                         barmode="stack")
    return figure


# Tournament Analytics

def render_tournament(open_connection=open_reader):
    st.header("Tournament Analytics")
    try:
        conn = open_connection()
        try:
            data = tournament.load_tournaments(conn)
        finally:
            conn.close()
    except FAILURES as error:
        st.error(reason_text(failure_code(error)))
        return
    snapshot = data.snapshot
    st.text(f"Snapshot {show(snapshot['snapshot_id'])} · "
            f"phiên bản {show(snapshot['metric_version'])} · "
            f"công bố {show(snapshot['published_at'])}")
    _table(tournament.source_status(data), {
        **_columns(source="Nguồn", status="Trạng thái", match_count="N trận"),
        "Lý do": lambda row: "" if row["reason"] is None
        else reason_text(row["reason"])})
    st.caption("Số Steam có thể gồm cả Ranked vì chưa tách được. "
               "Không dùng số này để so với giải.")
    if data.unlinked_count:
        st.text(f"{data.unlinked_count} trận nguồn giải chưa có liên kết, đã loại.")
    if data.reason is not None:
        st.warning("unsupported · " + reason_text(data.reason))
        return

    filters = _tournament_filters(data)
    matches = tournament.list_matches(data, filters)
    sample = tournament.coverage(data, filters)
    st.text(f"N = {sample['match_count']} trận · "
            f"đủ điều kiện {sample['eligible_count']} · "
            f"loại vì roster {sample['roster_invalid_count']} · tỷ lệ thiếu roster "
            + _rate(sample["roster_invalid_count"], sample["match_count"],
                    sample["roster_missing_rate"]))

    st.subheader("Các trận của giải")
    _section(matches, {
        **_columns(tournament_id="Giải", shard="Shard", match_id="Trận", map="Map",
                   mode="Mode", match_date="Ngày", team_count="Số đội"),
        "Metadata thiếu": lambda row: ", ".join(_FIELDS[name]
                                                for name in row["missing"])})
    st.subheader("Kết quả từng trận")
    st.caption("Rank do nguồn cung cấp cho từng trận. Đây không phải điểm giải. "
               "Mã đội chỉ có nghĩa trong một trận nên không cộng qua nhiều trận.")
    _section(tournament.list_teams(data, filters), {
        **_columns(tournament_id="Giải", match_id="Trận", rank="Rank nguồn"),
        "Đội": lambda row: _team(row["team_id"]),
        **_columns(kills="Kill", damage="Damage")})
    st.subheader("Người chơi")
    _section(tournament.list_players(data, filters), _columns(
        tournament_id="Giải", player="Người chơi", match_count="N trận",
        eligible_count="Đủ điều kiện", missing_count="Loại", kills="Kill",
        damage="Damage", kills_per_match="Kill/trận",
        damage_per_match="Damage/trận"))
    st.text(f"Lượt tham gia thiếu khóa: {tournament.missing_players(data, filters)}")
    st.subheader("Vũ khí")
    weapons = tournament.list_weapons(data, filters)
    if filters.team_id is None:
        for metric in ("hits", "kills"):
            total, unknown = sample[metric], sample["unknown_" + metric]
            st.text(f"{_METRICS[metric]} của trận đủ điều kiện: {show(total)} · "
                    f"unknown {show(unknown)} · tỷ lệ thiếu vũ khí "
                    + _rate(unknown, total, sample[metric + "_missing_rate"]))
    st.caption("Mỗi giải gộp mọi map và mode đang lọc. Để so hai giải, "
               "dùng bảng So sánh hai giải.")
    _section(weapons, _columns(
        tournament_id="Giải", weapon_id="Vũ khí", eligible_count="N trận có vũ khí",
        hits="Hit", kills="Kill", damage="Damage", hit_share="Tỷ trọng hit",
        kill_share="Tỷ trọng kill", kills_per_match="Kill/trận",
        damage_per_match="Damage/trận"))
    if len({row["tournament_id"] for row in weapons.rows}) > 1:
        # Side by side they would compare tournaments over different maps and modes.
        st.info("Chọn một giải để xem biểu đồ vũ khí.")
    elif any(row["kill_share"] is not None for row in weapons.rows):
        st.plotly_chart(weapon_figure(weapons.rows), key="tournament_weapon_chart")
    _render_comparison(data, filters)


def _tournament_filters(data):
    """Later filters only offer what the earlier ones keep."""
    def options(name):
        return [ALL, *sorted({row[name] for row in data.matches})]

    cells = st.columns(3)
    with cells[0]:
        tournament_id = _select("Giải", options("tournament_id"), "tournament_id")
        date_from = st.date_input("Từ ngày", value=None, key="tournament_from")
    with cells[1]:
        map_name = _select("Map", options("map"), "tournament_map")
        date_to = st.date_input("Đến ngày", value=None, key="tournament_to")
    with cells[2]:
        mode = _select("Mode", options("mode"), "tournament_mode")
    kept = tournament.Filters(
        tournament_id, map=map_name, mode=mode, date_from=_day(date_from),
        date_to=_day(date_to))
    matches = [(row["shard"], row["match_id"])
               for row in tournament.list_matches(data, kept).rows]
    match = _select("Trận", [ALL, *matches], "tournament_match",
                    lambda item: item if item == ALL else "/".join(item))
    team_id = None
    if match is not None:
        teams = sorted({row["team_id"] for row in data.teams
                        if tournament.match_key(row) == match})
        team_id = _select("Đội", [ALL, *teams], "tournament_team")
    else:
        st.caption("Chọn một trận để lọc theo đội.")
    return tournament.Filters(tournament_id, match, team_id, map_name, mode,
                              kept.date_from, kept.date_to)


def _day(value):
    return value if isinstance(value, date) else None


def _render_comparison(data, filters):
    st.subheader("So sánh hai giải")
    st.caption("Cùng map, mode, snapshot, phiên bản và định nghĩa. Bộ lọc trận và đội "
               "không áp dụng. " + reason_text("ranked_unverified"))
    ids = sorted({row["tournament_id"] for row in data.matches})
    if len(ids) < 2:
        st.info("Cần ít nhất hai giải có liên kết đã xác minh.")
        return
    left = _select("Giải thứ nhất", ids, "tournament_left")
    right = _select("Giải thứ hai", [name for name in ids if name != left],
                    "tournament_right")
    _section(tournament.compare_tournaments(data, left, right, filters), {
        **_columns(map="Map", mode="Mode"),
        "Chỉ số": lambda row: _METRICS[row["metric"]] + (
            "" if row["weapon_id"] is None else " · " + row["weapon_id"]),
        **_columns(left=left, left_n=f"N {left}", right=right, right_n=f"N {right}",
                   difference="Chênh lệch"),
        "Lý do": lambda row: "" if row["reason"] is None
        else reason_text(row["reason"])})
    st.caption("Độ phủ của từng phía. Hit và kill chỉ tính trận đủ điều kiện.")
    _section(tournament.compare_coverage(data, left, right, filters), _columns(
        map="Map", mode="Mode", tournament_id="Giải", match_count="N trận",
        eligible_count="Đủ điều kiện", roster_invalid_count="Loại vì roster",
        roster_missing_rate="Tỷ lệ thiếu roster", hits="Hit",
        unknown_hits="Hit unknown", hits_missing_rate="Tỷ lệ hit thiếu vũ khí",
        kills="Kill", unknown_kills="Kill unknown",
        kills_missing_rate="Tỷ lệ kill thiếu vũ khí"))


# Live Tournament Analytics

def render_live(open_connection=open_reader):
    st.header("Live Tournament Analytics")
    st.warning("MÔ PHỎNG · mọi phiên là dữ liệu lịch sử phát lại, "
               "không phải live chính thức.")
    interval = st.number_input("Chu kỳ đọc (giây)", min_value=1,
                               value=DEFAULT_POLL_S, key="live_interval")
    if "live_poller" not in st.session_state:
        st.session_state["live_poller"] = live.Poller(open_connection)
    st.fragment(_live_body, run_every=float(interval))()


def _live_body():
    poller = st.session_state["live_poller"]
    poll = poller.poll(st.session_state.get("live_key"))
    if not poll.sessions:
        if poll.stale:
            st.error("stale · " + reason_text(poll.error) + " Chưa có mốc nào.")
        else:
            st.info("Đang chờ event. Chưa có phiên mô phỏng nào.")
        return
    keys = [live.session_key(row) for row in poll.sessions]
    simulation_id = _select("Phiên mô phỏng", list(dict.fromkeys(
        key[0] for key in keys)), "live_simulation")
    match = _select("Trận", [key[1:] for key in keys if key[0] == simulation_id],
                    "live_match", "/".join)
    key = (simulation_id, *match)
    if key != st.session_state.get("live_key"):
        # The poll above was for another session. Read the chosen one.
        st.session_state["live_key"] = key
        poll = poller.poll(key)
    if poll.stale:
        st.error(f"stale · {reason_text(poll.error)} "
                 f"Đang giữ mốc đọc lúc {show(poll.read_at)}.")
    if poll.detail is None:
        st.info("Chưa đọc được phiên này.")
        return
    _render_session(poll)


def _render_session(poll):
    detail, session = poll.detail, poll.detail.session
    st.text(live.source_label(session))
    reason = "" if session["reason"] is None else f" ({session['reason']})"
    st.text(f"Trạng thái: {_STATUS.get(session['status'], MISSING)}{reason} · "
            f"tốc độ {show(session['playback_speed'])}x · "
            f"phiên bản {show(session['version'])}")
    st.text(f"Đọc lúc {show(poll.read_at)} · ghi lúc {show(session['synced_at'])} · "
            f"event cuối vào lúc {show(session['last_ingestion_at'])} · "
            f"lag Kafka {show(session['topic_lag'])}")
    if live.is_waiting(session):
        st.info("Đang chờ event.")
        return

    cells = st.columns(6)
    for cell, (title, value) in zip(cells, (
            ("Clock", show_clock(session["elapsed_s"])),
            ("Phase", session["phase"]),
            ("Người còn sống", show(session["alive"])),
            ("Đội còn sống", show(session["alive_teams"])),
            ("Kill", show(session["kills"])),
            ("Damage", show(session["damage"])))):
        cell.metric(title, value)
    if session["alive"] is None:
        st.caption("Người còn sống chưa xác định. "
                   + reason_text(session["alive_reason"]))

    team_id = _select("Đội", [ALL, *sorted(row["team_id"] for row in detail.teams)],
                      "live_team")
    phase = _select("Phase", [ALL, *live.phases_of(detail)], "live_phase")
    view = live.view_session(detail, team_id, phase)

    st.subheader("Xếp hạng trong trận")
    st.caption("Theo kill rồi damage, bằng nhau thì đồng hạng, tính toàn trận. "
               "Không phải điểm giải.")
    if view.teams:
        _table(view.teams, {
            "Hạng": lambda row: row["place"],
            "Đội": lambda row: _team(row["team_id"]),
            **_columns(kills="Kill", damage="Damage", hits="Hit")})
    else:
        st.info(reason_text("roster_invalid"))

    st.subheader("Kill feed")
    if view.feed:
        _table(view.feed, {
            "Clock": lambda row: show_clock(row["elapsed_s"]),
            **_columns(event_index="Index", phase="Phase"),
            "Đội hạ": lambda row: _team(row["killer_team"]),
            "Đội mất người": lambda row: MISSING if row["victim_team"] is None
            else _team(row["victim_team"])})
    else:
        st.info("Chưa có kill nào khớp bộ lọc.")

    st.subheader("Cửa sổ 60 giây")
    st.caption("Tính cho cả trận, không tách theo đội.")
    _table(view.windows, _columns(window_start_s="Từ giây", phase="Phase",
                                  events="Event", hits="Hit", kills="Kill",
                                  damage="Damage"))
    for metric in ("hits", "damage"):
        if any(row[metric] is not None for row in view.windows):
            st.plotly_chart(window_figure(view.windows, metric),
                            key=f"live_{metric}_chart")

    st.subheader("So với lịch sử cùng mốc")
    st.text(f"Snapshot lịch sử {show(session['baseline_snapshot_id'])} · "
            f"ngưỡng N {show(session['baseline_min_matches'])}")
    _table(live.compare(detail, team_id, phase), {
        "Chỉ số": lambda row: _METRICS[row["metric"]],
        **_columns(current="Hiện tại", baseline="Trung bình lịch sử",
                   difference="Chênh lệch", n="N"),
        "Lý do": lambda row: "" if row["reason"] is None
        else reason_text(row["reason"])})
