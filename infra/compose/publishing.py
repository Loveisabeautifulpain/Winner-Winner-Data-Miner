"""Publish a batch only if its checksums and totals are right, and roll back.

Totals are {"matches", "hits", "kills", "damage"}, damage as plain decimal text.

publish_checked(conn, batch_path, *, historical, unified, previous=None, data=None)
    0. data is the section "data" of the release manifest. The manifest of the batch
       must have the checksum and the IDs in it, else ReleaseError. Always pass it for
       a release. Without it the batch is only compared with its own manifest.
    1. load_batch verifies every file. A wrong checksum raises InvalidInput.
    2. The totals of the batch must equal historical, else CheckFailed.
       Up to here nothing was written.
    3. The batch becomes active, in one transaction of services.serving.
    4. The unified totals must equal unified. Otherwise the pointer goes back to the
       batch previous, and CheckFailed is raised.
    previous is the batch of the snapshot that is active now. It is mandatory if there
    is one, and it is verified before step 3.
rollback(conn, batch_path)
    Make the snapshot of an earlier batch active again. Matches of path A that this
    snapshot does not cover come back in recent, so unified totals may stay the same.
"""

from decimal import Decimal

from infra.compose.release import ReleaseError, check_batch
from services.serving import (
    canonical_state,
    current,
    fetch,
    load_batch,
    publish_snapshot,
)


class CheckFailed(ReleaseError):
    """The totals are not the expected ones."""


def plain(value):
    return None if value is None else format(Decimal(value).normalize(), "f")


def _totals(matches, rows):
    """rows are (metric, n, value) of Gold contributions."""
    rows = [row for row in rows if row[0] in ("team_damage", "team_kills")]
    hits = [row for row in rows if row[0] == "team_damage"]
    return {"matches": matches, "hits": sum(row[1] for row in hits),
            "kills": sum(row[1] for row in rows if row[0] == "team_kills"),
            "damage": plain(sum((row[2] for row in hits), Decimal(0)))}


def snapshot_totals(snapshot):
    return _totals(len(snapshot.matches), [
        (row.metric, row.n, row.value) for match in snapshot.matches
        for row in match.contributions if row.status == "available"])


def historical_totals(conn):
    rows = fetch(conn, "historical", status="available")
    return _totals(len({(row["shard"], row["match_id"]) for row in rows}),
                   [(row["metric"], row["n"], row["value"]) for row in rows])


def unified_totals(conn):
    state = canonical_state(conn)
    return {"matches": state["match_count"], "hits": state["hits"],
            "kills": state["kills"], "damage": plain(state["damage"])}


def _compare(name, expected, actual):
    if expected != actual:
        raise CheckFailed(f"{name} totals: expected {expected}, actual {actual}")


def _identity(row):
    return row["snapshot_id"], row["metric_version"]


def publish_checked(conn, batch_path, *, historical, unified, previous=None, data=None):
    if data is not None:
        check_batch(batch_path, data)
    snapshot = load_batch(batch_path)
    _compare("historical", historical, snapshot_totals(snapshot))
    before, fallback = current(conn), None
    if before["snapshot_id"] is not None and _identity(before) != (
            snapshot.snapshot_id, snapshot.metric_version):
        if previous is None:
            raise ReleaseError("needs the batch of the active snapshot to roll back")
        fallback = load_batch(previous)
        if (fallback.snapshot_id, fallback.metric_version) != _identity(before):
            raise ReleaseError("previous is not the batch of the active snapshot")
    result = publish_snapshot(conn, snapshot,
                              expected_generation=before["generation"])
    try:
        _compare("unified", unified, unified_totals(conn))
    except CheckFailed:
        if fallback is not None:
            publish_snapshot(conn, fallback, expected_generation=result.generation)
        raise
    return result


def rollback(conn, batch_path):
    return publish_snapshot(conn, load_batch(batch_path),
                            expected_generation=current(conn)["generation"])
