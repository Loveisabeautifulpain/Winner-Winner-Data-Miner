"""Data Overview and Historical Analytics (TASK-011).

Run: streamlit run apps/dashboard/app.py with WWDM_PG_DSN. The login needs the role
wwdm_reader. Nothing but the views of serving is read.

Stable API:

read_snapshot(conn) -> Snapshot
    Every row that both pages need, from one transaction and one generation. conn is
    an idle connection of services.serving.connect(). Rows contain match and player
    keys, so do not show a Snapshot. Pages, charts and figures have none.
options(snapshot) -> {filter: values}
overview(snapshot, filters=Filters()) -> Page
history(snapshot, filters=Filters()) -> Page
    Pure. Filters(source, map, mode, date_from, date_to, weapon, phase, kind), None
    means all and dates are inclusive. overview ignores the last three.
figure(chart) -> plotly Figure, or None if chart.state is not "ok"

Page has provenance, match_count, removed, excluded, charts {key: Chart} with the keys
of OVERVIEW_CHARTS or HISTORY_CHARTS in every state, and stats {key: Stat} for
overview: matches, event_indices, source_bytes and players.

Chart has state, match_count (N), n, unknown, missing_rate, excluded, note and points.
A point is a dict with label, value and mostly numerator and denominator. Further
fields: group, match_count and bot_share (combat_density), map, x and y (locations),
players and missing_key (participant_kinds), share (histograms), uncovered
(run_complete), missing, missing_rate and reasons (feature_matches, feature_values).
numerator / denominator is the value, except in histograms, where it is share and the
value is the count.

Semantics to rely on:

- States are ok, empty, zero_denominator, missing, missing_coordinates, rule_not_run
  and unsupported_filter. Only ok has a figure, and points only exist with ok or, for
  the feature charts, with value None where a denominator is 0.
- weapon, phase and kind select the matches in which they were observed. N, n, unknown,
  missing_rate and denominators all use these matches. A selected weapon is shown
  alone, but its share still divides by all known weapons of these matches.
- A chart whose metric cannot be split by a selected weapon, phase or kind has the
  state unsupported_filter instead of numbers for something else.
- unknown is never part of a share of weapons, kinds of hits or distances. In
  matches_by_map_mode and participant_kinds it is a bar of its own, because these
  divide by all matches and all participants.
- players counts distinct (shard, player_key). Participants without a key are in its
  missing, not in its value.
- source_bytes adds known sizes. Its state is missing while a match lacks one, and
  missing is None if the view does not tell how many do.
- provenance belongs to its page: latest_match_date, sources and pending use the
  matches of that page after its filters. They can differ between the two pages.
- The feature charts have no n, unknown, missing_rate or excluded of their own, since
  every point has its own denominator. In a point, missing counts matches
  (feature_matches) or rejected rows (feature_values), missing_rate is missing /
  denominator or None if that is 0, and reasons is text such as "no_team=2", or "".
- run_complete has one point for each run linked to the snapshot, 0 included. Without
  linked runs the state is missing.
"""

from apps.dashboard.figures import figure
from apps.dashboard.model import (
    HISTORY_CHARTS,
    OVERVIEW_CHARTS,
    Chart,
    Filters,
    Page,
    Snapshot,
    Stat,
    history,
    options,
    overview,
    read_snapshot,
)

__all__ = [
    "Chart",
    "Filters",
    "HISTORY_CHARTS",
    "OVERVIEW_CHARTS",
    "Page",
    "Snapshot",
    "Stat",
    "figure",
    "history",
    "options",
    "overview",
    "read_snapshot",
]
