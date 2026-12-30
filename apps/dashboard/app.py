"""Streamlit page. Run: streamlit run apps/dashboard/app.py, with WWDM_PG_DSN set."""

import sys
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import streamlit as st

# streamlit run puts only the directory of this file on the path.
ROOT = str(Path(__file__).resolve().parents[2])
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from apps.dashboard.figures import figure  # noqa: E402
from apps.dashboard.model import (  # noqa: E402
    EMPTY,
    OK,
    Filters,
    history,
    options,
    overview,
    read_snapshot,
)
from services.serving import ServingError, connect  # noqa: E402

ALL = "Tất cả"
FEATURE_CHARTS = ("feature_matches", "feature_values")  # quality is in the points
STATES = {
    EMPTY: "Không có dữ liệu",
    "zero_denominator": "Thiếu dữ liệu, mẫu số bằng 0",
    "missing": "Thiếu dữ liệu",
    "missing_coordinates": "Thiếu tọa độ",
    "rule_not_run": "Chưa chạy rule",
    "unsupported_filter": "Không hỗ trợ bộ lọc này",
}


def main():
    st.set_page_config(page_title="Winner Winner Data Miner", layout="wide")
    st.title("Winner Winner Data Miner")
    st.sidebar.button("Đọc lại snapshot")  # any interaction reads again
    try:
        with closing(connect()) as conn:
            data = read_snapshot(conn)
    except (psycopg.Error, ServingError) as error:
        # The message could contain the address of the server.
        st.error("Không đọc được PostgreSQL: " + type(error).__name__)
        return
    filters = _filters(options(data))
    # Both pages come from the same rows, so they always have the same version.
    pages = overview(data, filters), history(data, filters)
    for tab, page in zip(st.tabs(["Tổng quan", "Lịch sử"]), pages):
        with tab:
            # weapon, phase and kind only narrow the history, so the newest match
            # and the sources can differ between the tabs.
            _provenance(page.provenance)
            _page(page)


def _filters(values):
    def choose(name, label, place):
        chosen = place.selectbox(label, [ALL, *values[name]], key=name)
        return None if chosen == ALL else chosen

    common = st.sidebar.container()
    common.subheader("Bộ lọc chung")
    found = {name: choose(name, label, common) for name, label in (
        ("source", "Nguồn"), ("map", "Map"), ("mode", "Mode"))}
    found["date_from"] = common.date_input("Từ ngày (UTC)", value=None,
                                           key="date_from")
    found["date_to"] = common.date_input("Đến ngày (UTC)", value=None, key="date_to")
    narrow = st.sidebar.container()
    narrow.subheader("Chỉ cho Lịch sử")
    found |= {name: choose(name, label, narrow) for name, label in (
        ("weapon", "Vũ khí"), ("phase", "Phase"), ("kind", "Kind"))}
    return Filters(**found)


def _provenance(facts):
    published = facts["published_at"]
    age = "chưa công bố"
    if published is not None:
        hours = (datetime.now(timezone.utc) - published).total_seconds() / 3600
        age = f"{published.astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC, {hours:.1f} giờ trước"
    st.text(f"Snapshot {facts['snapshot_id']} · chỉ số {facts['metric_version']} · "
            f"generation {facts['generation']}")
    st.text(f"Công bố {age} · trận mới nhất sau lọc {facts['latest_match_date']}")
    with st.expander("Nguồn gốc và chất lượng"):
        st.text(f"Định nghĩa: {facts['definition']}\nBatch: {facts['batch_id']}\n"
                f"Bins: {facts['bins_version']}\n"
                f"Trận theo nguồn: {_counts(facts['sources'])}\n"
                f"Trận chờ revision mới: {_counts(facts['pending'])}\n"
                f"Trận lỗi trong cả snapshot, không lọc được: "
                f"{_counts(facts['failed'])}")


def _page(page):
    st.text(f"N = {page.match_count} trận distinct · loại bởi lọc: "
            f"{_counts(page.removed)} · hạn chế: {_counts(page.excluded)}")
    if page.stats:
        for column, stat in zip(st.columns(len(page.stats)), page.stats.values()):
            column.metric(stat.title, "thiếu dữ liệu" if stat.value is None
                          else f"{stat.value:,}")
            if stat.state != OK or stat.missing:
                column.text(f"{'?' if stat.missing is None else stat.missing} "
                            f"{stat.note}")
    for chart in page.charts.values():
        _chart(chart)


def _chart(chart):
    st.subheader(chart.title)
    drawn = figure(chart)
    if drawn is None:
        show = st.info if chart.state == EMPTY else st.warning
        show(STATES[chart.state])
    else:
        st.plotly_chart(drawn, use_container_width=True, key="chart_" + chart.key)
    if chart.key in FEATURE_CHARTS and chart.points:
        st.text(f"N = {chart.match_count} · chất lượng theo feature · event_type:")
        st.text("\n".join(_quality(point) for point in chart.points))
    else:
        rate = "không có" if chart.missing_rate is None else f"{chart.missing_rate:.1%}"
        st.text(f"N = {chart.match_count} · n = {_number(chart.n)} · "
                f"unknown = {_number(chart.unknown)} · tỷ lệ thiếu = {rate} · "
                f"loại: {_counts(chart.excluded)}")
    if chart.note:
        st.text(chart.note)
    if chart.points:
        with st.expander("Số liệu"):
            st.dataframe(list(chart.points), key="table_" + chart.key)


def _quality(point):
    """One line of a feature chart. A denominator of 0 has no rate."""
    whole, rate = point["denominator"], point["missing_rate"]
    return (f"{point['label']}: đủ điều kiện {point['numerator']}/{whole} · "
            f"thiếu {point['missing']}/{whole} "
            f"({'thiếu dữ liệu' if rate is None else f'{rate:.1%}'}) · "
            f"loại: {point['reasons'] or 'không'}")


def _number(value):
    return "không có" if value is None else value


def _counts(counts):
    return ", ".join(f"{name} {n}" for name, n in counts.items()) or "không"


if __name__ == "__main__":
    main()
