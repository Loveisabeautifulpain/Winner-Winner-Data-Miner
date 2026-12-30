"""Third-party detector, timeline and evaluation (TASK-013). Standard library only.

Stable API:

detect_match(match, events, config=RuleConfig()) -> (rows, counts)
    Pure. match is a Silver matches row, events all Silver events of that match.
detect_snapshot(snapshot_path, output_root, config=RuleConfig()) -> EpisodeRun
    Publishes output_root/{run_id}/ with episodes.jsonl, episode_statistics.jsonl
    and manifest.json from a snapshot of pipelines.normalize. EpisodeRun has run_id,
    path, manifest, episodes, statistics and reused. load_run(path) reads it again.
aggregate(episodes, matches, columns=GROUP_COLUMNS), select(episodes, matches, **f)
    Gold rows, and the episodes of a group. matches is load_matches(snapshot_path).
timeline(episode, events, *, gap_s=15, context_s=15, blind=False)
    {"episode", "events"}: events by time and index, with offset_s and role.
draw_sample(episodes, *, seed, size=50, holdout_fraction=0.5)
load_labels(path)
evaluate(episodes, matches, plan, labels, *, blind_reviewers=(), decision=None)
    Sample, label CSV with LABEL_COLUMNS, and the report of both rules.

run_episodes in pipelines/spark/episodes.py computes the same tables on Spark.
Command line: python -m pipelines.episodes --help

Semantics to rely on:

- Every episode has one row per rule version, third_party_v0.1 and
  time_baseline_v0.1, with the same episode_id. Teams of a pair are in numeric
  order. The ID uses shard, match, pair and start_index only.
- The window is closed on both sides and compared by time: from the opening hit to
  gap_s after the last pair hit. The reply must be strictly earlier than the outside
  hit. The nearest pair hit is the last one before it by (event_at, event_index).
- The first candidate wins, then TRUNCATED, then the first ambiguous outside hit,
  then DISTANT_ONLY or NO_ENTRY. A window is truncated if the match has no verified
  end_at and its last event is before the end of the window.
- evidence_indices are the opening hit, the reply if the episode has one, the
  nearest pair hit and the deciding outside hit, without repeats. DISTANT_ONLY,
  EARLY_OR_TIED and MISSING_LOCATION also name that outside hit and its team in
  entrant_team. This is no claim that the team entered. TRUNCATED names neither.
- A candidate of the baseline has the reason TIME_ENTRY. Its distance_m is
  informative, or null if a location is missing.
- Only squad and squad-fpp matches with a valid roster have episodes. The counts of
  the manifest give all other matches and damage rows by reason.
- Rates with the denominator 0 are null in Gold and "N/A" in an evaluation.
- An evaluation without labels is "NOT RUN". No quality threshold exists, so the
  decision stays "PENDING" until people give one with a rationale.
- In a set of an evaluation, episodes and matches are the planned sample, labelled
  and labelled_matches the part that people labelled. The limit sample_below_target
  looks at the labelled part only.
"""

from pipelines.episodes.contract import (
    DETECTOR_VERSION,
    KEYS,
    LOCKED_VERSIONS,
    TABLES,
    THIRD_PARTY,
    TIME_BASELINE,
    EpisodeError,
    RuleConfig,
)
from pipelines.episodes.evaluate import (
    LABEL_COLUMNS,
    draw_sample,
    evaluate,
    load_labels,
)
from pipelines.episodes.groups import GROUP_COLUMNS, aggregate, select, timeline
from pipelines.episodes.rule import detect_match, episode_id
from pipelines.episodes.store import (
    EpisodeRun,
    detect_snapshot,
    load_events,
    load_matches,
    load_run,
)

__all__ = [
    "DETECTOR_VERSION",
    "EpisodeError",
    "EpisodeRun",
    "GROUP_COLUMNS",
    "KEYS",
    "LABEL_COLUMNS",
    "LOCKED_VERSIONS",
    "RuleConfig",
    "TABLES",
    "THIRD_PARTY",
    "TIME_BASELINE",
    "aggregate",
    "detect_match",
    "detect_snapshot",
    "draw_sample",
    "episode_id",
    "evaluate",
    "load_events",
    "load_labels",
    "load_matches",
    "load_run",
    "select",
    "timeline",
]
