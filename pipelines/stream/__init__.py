"""Kafka to incremental contributions (TASK-009).

Stable API:

run_stream(spark, StreamConfig(...), *, stop=None, clock=time.time,
           after_write=None)
    Structured Streaming from the topic of a mode into its ledger. Returns when
    the topic is read up to its end, or when stop (threading.Event) is set.

open_ledger(StreamConfig(...), *, clock=time.time)
    The ledger of a stream that is not running, as a context manager.

Ledger(path, mode, *, data_root, manifest_dir, grace_s, timeout_s, revival_rule,
       clock)
    process(rows, batch_id) applies a micro-batch without Spark. rows are dicts
    with topic, partition, offset, key, value and headers [(name, bytes)].
    sweep() applies grace and timeout. Read with sessions(), contributions(),
    events(), corrections(), runs(), logical_state() and rows(table) for the
    tables quarantine, batches, batch_offsets and lag.

Publishing is in Go:
    go run ./internal/simulator/publisher --mode incremental|simulation
        --match-id ID --data-dir DIR --manifest-dir DIR --broker HOST:PORT
        [--speed N] [--queue N] [--attempts N]

Semantics to rely on:

- mode is "incremental" (path A) or "simulation" (path B). Each has its own topic,
  ledger and checkpoint. Nothing here writes Silver or Gold.
- A session is (simulation_id, shard, match_id, revision), with simulation_id ""
  on path A. An event counts once per session and event_index. Path B keeps the
  first revision of a match, others go to quarantine as revision_conflict.
- If the manifest of snapshot_id is readable, a record must agree with it before it
  can create a session: shard, match and revision (else revision_conflict), and
  source_type with tournament_id (else source_conflict). Source steam and shard
  steam need each other (else invalid_source). A run whose records are all refused
  has no session and is not in runs().
- source_type and tournament_id of sessions() are verified: they come from an event
  that agrees with a readable manifest. Until there is one, source_type is
  "unknown" and tournament_id is None, whatever the envelopes claim. Events still
  count, and an unverified claim does not refuse events with another claim.
- payload must have the _T and _D that event_type and event_time come from (else
  payload_mismatch).
- The same event with another payload is payload_conflict, and the first one
  stays. Quarantine has position and reason, never content.
- metadata comes from manifest_dir/{snapshot_id}.json and Bronze. Verified metadata
  is read once per revision and shared by the sessions whose manifest is readable.
  If it is missing when a session starts, events of that session still count, but
  its hits, damage, kills and alive are None and metadata_reason or alive_reason
  says why. Other sessions of the revision are not affected.
- A ledger with an older table layout is refused with StreamError. Rebuild it with
  a new generation.
- contributions have absolute values per window, phase, metric and dimension:
  events by event type, hits (value is damage) and kills by team. Windows are
  [start + 60 i, start + 60 (i + 1)) from LogMatchStart. Without it they start at
  the first event and anchor_source is "first_event". Earlier events have a
  negative window_index.
- status is open until MatchEnd and StreamComplete reconcile with the ledger by
  count and digest, then complete. After grace_s the session leaves memory. If it
  does not reconcile within timeout_s of the last new record it is incomplete,
  and reason says why. truncated means that there was no LogMatchEnd.
- A record for a released session is a correction: the session is rebuilt from
  the ledger and gets a new version.
- backlog in batch_offsets counts the records of a micro-batch that were read
  before its checkpoint. lag is the latest offset minus the end of the batch.
"""

from pipelines.stream.contract import (
    INCREMENTAL,
    NO_REVIVAL,
    SIMULATION,
    TOPICS,
    StreamError,
)
from pipelines.stream.ledger import Ledger
from pipelines.stream.query import StreamConfig, open_ledger, run_stream

__all__ = [
    "INCREMENTAL",
    "Ledger",
    "NO_REVIVAL",
    "SIMULATION",
    "StreamConfig",
    "StreamError",
    "TOPICS",
    "open_ledger",
    "run_stream",
]
