"""Plotly figures of the charts in model. No I/O and no calculation of metrics."""

import plotly.graph_objects as go
from plotly.subplots import make_subplots

from apps.dashboard.model import OK

SHARES = ("matches_by_map_mode", "events_by_type", "participant_kinds",
          "feature_matches", "feature_values", "weapon_hits", "weapon_kills",
          "hit_kinds")
LOCATIONS = ("kill_location", "death_location")
_AXES = {  # key -> (x title, y title)
    "run_complete": ("run", "cặp hoàn tất"),
    "damage_histogram": ("damage mỗi hit (điểm)", "hit"),
    "damage_by_distance": ("khoảng cách (m)", "damage mỗi hit (điểm)"),
    "combat_density": ("phase", "hit mỗi phút"),
    "survival": ("thời gian sống (s)", "participant"),
}


def figure(chart):
    """Plotly figure of a Chart, or None if its state is not OK.

    Points without a value are left out: a missing rate is never drawn as 0.
    """
    if chart.state != OK:
        return None
    points = [point for point in chart.points if point["value"] is not None]
    if chart.key in LOCATIONS:
        result = _maps(points)
    elif chart.key in SHARES:
        result = _shares(points)
    else:
        result = _columns(points, *_AXES[chart.key])
    n = "" if chart.n is None else f", n={chart.n}"
    result.update_layout(
        title={"text": f"{chart.title} · N={chart.match_count}{n}"},
        meta={"key": chart.key, "match_count": chart.match_count, "n": chart.n,
              "unknown": chart.unknown, "missing_rate": chart.missing_rate})
    return result


def _shares(points):
    result = go.Figure(go.Bar(
        orientation="h", x=[point["value"] for point in points],
        y=[point["label"] for point in points],
        text=[f"{point['numerator']}/{point['denominator']}" for point in points],
        customdata=[[point["numerator"], point["denominator"]] for point in points],
        hovertemplate="%{y}<br>%{x:.1%} = %{customdata[0]}/%{customdata[1]}"
                      "<extra></extra>"))
    result.update_xaxes(tickformat=".0%", range=[0, 1], title_text="tỷ trọng")
    result.update_yaxes(type="category", autorange="reversed")
    result.update_layout(height=max(300, 120 + 24 * len(points)))
    return result


def _columns(points, x_title, y_title):
    result = go.Figure()
    for name in dict.fromkeys(point.get("group") for point in points):
        rows = [point for point in points if point.get("group") == name]
        result.add_bar(
            name=name, x=[point["label"] for point in rows],
            y=[point["value"] for point in rows],
            customdata=[[point.get("numerator"), point.get("denominator")]
                        for point in rows],
            showlegend=name is not None)
    result.update_xaxes(
        type="category", title_text=x_title, categoryorder="array",
        categoryarray=list(dict.fromkeys(point["label"] for point in points)))
    result.update_yaxes(title_text=y_title, rangemode="tozero")
    result.update_layout(barmode="group")
    return result


def _maps(points):
    """One heatmap for each map, since cells of two maps are different places."""
    names = list(dict.fromkeys(point["map"] for point in points))
    result = make_subplots(rows=len(names), cols=1, subplot_titles=names)
    for row, name in enumerate(names, 1):
        cells = {(point["x"], point["y"]): point["value"]
                 for point in points if point["map"] == name}
        columns = range(min(x for x, _ in cells), max(x for x, _ in cells) + 1)
        lines = range(min(y for _, y in cells), max(y for _, y in cells) + 1)
        result.add_trace(go.Heatmap(
            name=name, x=list(columns), y=list(lines),
            z=[[cells.get((x, y)) for x in columns] for y in lines],
            coloraxis="coloraxis", hoverongaps=False), row=row, col=1)
    result.update_xaxes(title_text="ô x")
    result.update_yaxes(title_text="ô y", autorange="reversed")  # north is up
    result.update_layout(coloraxis={"colorscale": "Reds", "cmin": 0,
                                    "colorbar": {"title": {"text": "số lần"}}},
                         height=420 * len(names))
    return result
