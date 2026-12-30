"""PostgreSQL serving layer and reconciliation (TASK-010).

Stable API. conn is a psycopg connection without an open transaction, best from
connect(). Every write is one transaction and raises a ServingError subclass if
nothing was written: InvalidInput, StaleWriter or Conflict.

connect(dsn=None)
    Autocommit connection, by default to WWDM_PG_DSN.
install(conn)
    Create schemas, roles and views from db/serving.sql. Can run again.

load_batch(batch_path) -> GoldSnapshot
    Verified files of a TASK-007 batch, read without Spark.
read_ledger(path, mode, *, playback_speeds=None) -> iterator of StreamSession
    State of a TASK-009 ledger file, also while its stream is running. mode is
    "incremental" or "simulation".

publish_snapshot(conn, snapshot, *, expected_generation, after_write=None)
    Load a GoldSnapshot and switch historical and coverage to it. Returns
    PublishResult(generation, reused). expected_generation is
    current(conn)["generation"] from before the snapshot was computed; it is 0 in
    a new database. after_write(step) runs inside the transaction at "loaded" and
    "switched" and may raise.
load_run(results_path) -> CollectorRun
    Final results of a finished runs/{run_id}/results.jsonl.
publish_runs(conn, runs, *, snapshot_id, metric_version)
    Link CollectorRuns to a snapshot that is already published. Returns the number
    of new runs.
publish_recent(conn, sessions, *, after_write=None)
    Write sessions of path A. after_write("written") runs before each commit.
write_sessions(conn, sessions, *, baseline_min_matches=5, after_write=None)
    Write sessions of path B as the role wwdm_simulation.

current(conn), fetch(conn, view, **filters), canonical_state(conn)
    The active snapshot, rows of a view in VIEWS as dicts, and
    {"checksum", "match_count", "hits", "kills", "damage"} of the canonical data.
reading(conn)
    Context manager: all reads inside see one generation.

Records can also be built by hand, see services/serving/contract.py.

Semantics to rely on:

- revision is match_sha256.telemetry_sha256 in lower case hex. GoldMatch needs one
  contribution Contribution("*", "matches", "*", 1). Its timeline, if any, must add
  up to team_damage and team_kills by phase and team. The same holds for events and
  contributions of a StreamSession.
- unified is historical plus recent, by contribution. It only has the metrics that
  both paths define in the same way: matches, team_damage (n is hits, value is
  damage) and team_kills. Use unified_totals for counts of distinct matches.
- recent has the matches that the active snapshot does not cover, whatever their
  revision there. Only complete sessions get contributions. Open and incomplete
  ones are in serving.run_status, and a match that was complete keeps its last
  complete state. Of several revisions, the one first seen last counts.
- A covered match keeps its revision until a snapshot covers the new one. Until then
  it is in pending. This includes a covered match that is in failed of the next
  snapshot: its old rows are copied to the new load. If the two snapshots have
  other rules, or the next one was loaded before without that match, publishing
  raises InvalidInput instead.
- Within a revision, or a simulation, a session with a lower version than the stored
  one raises StaleWriter on both paths. The same version can be written again.
- Publishing the active snapshot again changes nothing and returns reused=True. A
  retry of any older writer raises StaleWriter. The same snapshot_id and
  metric_version with other content raises Conflict. An earlier snapshot can be made
  active again. Nothing deletes old snapshots.
- wwdm_simulation can write the schema simulation only. A simulation stays with the
  first revision of a match, another one raises Conflict.
- session_view pins the snapshot that is active at the first write as its baseline,
  with the minimum N. A session written before any snapshot stays at no_cutoff.
  Baseline and delta columns are null, never 0, if baseline_reason is set:
  roster_invalid, start_unverified, cohort_unknown, no_cutoff, definition_mismatch,
  phase_unknown or insufficient_sample. baseline_n is always there. The window rate
  has a sample of its own, baseline_window_n: the matches of baseline_n that had
  lasted as long as the window. Below the minimum only the rate and its delta are
  null.
- The unknown phase is no phase for the baseline, and a phase that comes back in a
  match is not comparable either.
- load_batch accepts events without event_at. The match keeps its contributions and
  quality, but it is in no baseline if a phase marker, a valid hit or a credited kill
  has no time.
- Rates with the denominator 0 are null. hits, kills and damage are null without a
  match with a valid roster.
- overview_runs has a row for every run and cohort of the active snapshot. Sum
  complete_count over a filter: 0 means that the run is known and completed nothing
  there. If no run was linked to the snapshot, run_id and complete_count are null and
  reason is "run_results_missing". Runs belong to one snapshot, so link them again
  after publishing the next one. The same run again changes nothing, and with other
  results it raises Conflict. A match that two runs completed counts once in each,
  and never changes the totals of overview. uncovered_complete_count is a total of
  the run that repeats in its rows: complete matches that the snapshot does not cover.
- overview.source_bytes adds the known sizes only. source_bytes_count is the number
  of matches that have one.
"""

from services.serving.contract import (
    BASELINE_MIN_MATCHES,
    DEFINITION,
    CollectorRun,
    CombatFact,
    Conflict,
    Contribution,
    FailedMatch,
    GoldMatch,
    GoldSnapshot,
    InvalidInput,
    Participant,
    PhaseSpan,
    Quality,
    RunResult,
    ServingError,
    StaleWriter,
    StreamEvent,
    StreamSession,
    Team,
    Timeline,
    WindowContribution,
)
from services.serving.reader import (
    VIEWS,
    canonical_state,
    connect,
    current,
    fetch,
    reading,
)
from services.serving.sources import load_batch, load_run, read_ledger
from services.serving.writer import (
    CANONICAL_ROLE,
    SIMULATION_ROLE,
    PublishResult,
    install,
    publish_recent,
    publish_runs,
    publish_snapshot,
    write_sessions,
)

__all__ = [
    "BASELINE_MIN_MATCHES",
    "CANONICAL_ROLE",
    "CollectorRun",
    "CombatFact",
    "Conflict",
    "Contribution",
    "DEFINITION",
    "FailedMatch",
    "GoldMatch",
    "GoldSnapshot",
    "InvalidInput",
    "Participant",
    "PhaseSpan",
    "PublishResult",
    "Quality",
    "RunResult",
    "SIMULATION_ROLE",
    "ServingError",
    "StaleWriter",
    "StreamEvent",
    "StreamSession",
    "Team",
    "Timeline",
    "VIEWS",
    "WindowContribution",
    "canonical_state",
    "connect",
    "current",
    "fetch",
    "install",
    "load_batch",
    "load_run",
    "publish_recent",
    "publish_runs",
    "publish_snapshot",
    "read_ledger",
    "reading",
    "write_sessions",
]
