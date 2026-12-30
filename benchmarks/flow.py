"""Times and offsets of the streaming path. Pure functions on recorded values.

Replay time is the schedule that a playback speed asks for. It belongs to the source
and is reported apart. Throughput always divides events by the whole wall time.
"""

import json
from collections import Counter
from pathlib import Path

from benchmarks.repeat import BenchmarkError, percentile
from pipelines.normalize.values import parse_instant


def epoch(text):
    """Epoch seconds of an RFC3339 time."""
    found = parse_instant(text)
    if found is None:
        raise ValueError("invalid time")
    return found.seconds + float("0." + (found.digits or "0"))


def replay_time(report, first_event, last_event):
    """Split the time of a complete session of the Go publisher.

    scheduled_s is the span of the source divided by the speed, 0 on path A. The rest
    of elapsed_s, delivery_s, is what the session took beyond its schedule. Events are
    also sent during the schedule, so delivery_s is not the total time of sending and
    is no denominator. ack_per_s is acknowledged events, without controls, over
    elapsed_s. A schedule therefore limits it.
    """
    if report["status"] != "complete":
        raise BenchmarkError("the session is not complete")
    span = epoch(last_event) - epoch(first_event)
    if span < 0:
        raise ValueError("the last event is before the first")
    speed = report["playback_speed"]
    scheduled = span / speed if speed else 0.0
    elapsed = report["elapsed_seconds"]
    return {"speed": speed or None, "events": report["sent_count"],
            "elapsed_s": elapsed, "scheduled_s": scheduled,
            "delivery_s": max(elapsed - scheduled, 0.0),
            "ack_per_s": report["sent_count"] / elapsed if elapsed else None}


def count_deliveries(messages):
    """{"records", "controls", "events", "distinct_events"} of Kafka messages.

    events counts every delivery of an event, distinct_events one per delivery key.
    """
    events, controls = Counter(), 0
    for message in messages:
        document = json.loads(message.value)
        if "event_id" in document:
            events[message.key, document["event_id"]] += 1
        elif "control_type" in document:
            controls += 1
        else:
            raise BenchmarkError("a record is neither an event nor a control")
    total = sum(events.values())
    return {"records": total + controls, "controls": controls, "events": total,
            "distinct_events": len(events)}


def throughput(counts, seconds):
    """Rates of each run over its wall time. Controls are only in records_per_s."""
    seconds = list(seconds)
    if not seconds or any(not value > 0 for value in seconds):
        raise ValueError("throughput needs positive seconds")
    return {"wall_s": seconds,
            "events_per_s": [counts["events"] / value for value in seconds],
            "records_per_s": [counts["records"] / value for value in seconds]}


def latency(ingested, visible):
    """p50 and p95 seconds from ingestion_time to the first readable view.

    ingested is {event: RFC3339 text}, visible {event: epoch seconds}, both read from
    the clock of one host. Every ingested event must have become visible.
    """
    if not ingested or ingested.keys() - visible.keys():
        raise BenchmarkError("events without a time in the view")
    values = [visible[key] - epoch(text) for key, text in ingested.items()]
    if min(values) < 0:
        raise BenchmarkError("an event was visible before its ingestion")
    return {"events": len(values), "p50_s": percentile(values, 50),
            "p95_s": percentile(values, 95), "max_s": max(values)}


def lag_by_partition(rows):
    """{batch_id: {partition: lag}} of the lag table of a ledger."""
    found = {}
    for row in rows:
        found.setdefault(row["batch_id"], {})[row["partition"]] = row["lag"]
    return {batch: dict(sorted(parts.items()))
            for batch, parts in sorted(found.items())}


def committed_batches(checkpoint):
    """Batch IDs that Structured Streaming has committed in a checkpoint."""
    folder = Path(checkpoint) / "commits"
    if not folder.is_dir():
        return set()
    return {int(path.name) for path in folder.iterdir() if path.name.isdecimal()}


def uncommitted(batches, committed):
    """Rows that were read into the ledger but whose batch was not committed.

    batches are rows of the ledger table batches. A repeated batch counts once.
    """
    rows = {row["batch_id"]: row["rows"] for row in batches}
    return sum(n for batch, n in rows.items() if batch not in committed)


def keys_by_partition(messages):
    """{"keys", "records", "partitions": {partition: {"keys", "records"}}}.

    Raises BenchmarkError if a key is in two partitions, which would lose its order.
    """
    places, records = {}, Counter()
    for message in messages:
        if places.setdefault(message.key, message.partition) != message.partition:
            raise BenchmarkError("a key is in two partitions")
        records[message.partition] += 1
    keys = Counter(places.values())
    return {"keys": len(places), "records": sum(records.values()),
            "partitions": {place: {"keys": keys[place], "records": records[place]}
                           for place in sorted(records)}}
