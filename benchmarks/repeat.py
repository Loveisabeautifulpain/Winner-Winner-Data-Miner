"""Repeated measurements: every run is kept, and outputs are compared before speed."""

import hashlib
import json
import math
import os
import statistics
import tempfile
import time
from contextlib import nullcontext
from pathlib import Path

MIN_REPEATS = 3  # of the protocol in docs/testing/test-strategy.md
NOT_RUN = "NOT RUN"
RESULT_SECTIONS = ("environment", "measurements", "not_run")


class BenchmarkError(Exception):
    """A measurement or a comparison is not valid. Holds names and counts only."""


def not_run(reason):
    if not reason:
        raise ValueError("NOT RUN needs a reason")
    return {"status": NOT_RUN, "reason": reason}


def percentile(values, q):
    """Nearest-rank percentile, so the result is always a measured value."""
    values = sorted(values)
    if not values or not 0 < q <= 100:
        raise ValueError("percentile needs values and 0 < q <= 100")
    return values[math.ceil(q / 100 * len(values)) - 1]


def spread(values):
    """All values in run order with median, min and max."""
    values = list(values)
    if not values:
        raise ValueError("no values")
    return {"values": values, "median": statistics.median(values),
            "min": min(values), "max": max(values)}


def digest_of(value):
    """SHA-256 of a JSON value. Decimals count as their text."""
    text = json.dumps(value, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(text.encode()).hexdigest()


def repeat(name, action, *, output, repeats=MIN_REPEATS, warmup=1, observe=None,
           scope=""):
    """Run action(index) warmup + repeats times. Returns (measurement, last value).

    output(value) is the logical result. It is computed outside the timed part and
    must be the same in every run, or BenchmarkError is raised. The warm-up runs are
    kept apart in warmup_s. observe() may return a context manager with a dict in
    .result, for example benchmarks.host.Usage. started and ended are epoch seconds.
    """
    if type(repeats) is not int or repeats < MIN_REPEATS:
        raise ValueError(f"repeats must be an integer of at least {MIN_REPEATS}")
    if type(warmup) is not int or warmup < 1:
        raise ValueError("warmup must be a positive integer")
    runs, digests, value = [], set(), None
    for index in range(warmup + repeats):
        watcher = nullcontext() if observe is None else observe()
        with watcher:
            started, begin = time.time(), time.perf_counter()
            value = action(index)
            seconds = time.perf_counter() - begin
        runs.append({"seconds": round(seconds, 6), "started": started,
                     "ended": started + seconds,
                     "usage": getattr(watcher, "result", None)})
        digests.add(digest_of(output(value)))
        if len(digests) != 1:
            raise BenchmarkError(name + ": the output changed between runs")
    measured = runs[warmup:]
    found = spread([run["seconds"] for run in measured])
    return {
        "name": name, "scope": scope, "output": digests.pop(),
        "warmup_s": [run["seconds"] for run in runs[:warmup]],
        "seconds": found["values"], "median_s": found["median"],
        "min_s": found["min"], "max_s": found["max"], "runs": measured}, value


def compare(factor, base, other):
    """Speed of two measurements that differ in one factor.

    Raises BenchmarkError unless both have the same output and scope. If the ranges
    overlap, conclusive is false and nothing is called slower.
    """
    if base["output"] != other["output"]:
        raise BenchmarkError(factor + ": the outputs differ, speed is not comparable")
    if base["scope"] != other["scope"]:
        raise BenchmarkError(factor + ": the scopes differ, speed is not comparable")
    conclusive = base["max_s"] < other["min_s"] or other["max_s"] < base["min_s"]
    slower = max((base, other), key=lambda item: item["median_s"])["name"]
    return {"factor": factor, "base": base["name"], "other": other["name"],
            "other_over_base": other["median_s"] / base["median_s"]
            if base["median_s"] else None,
            "conclusive": conclusive, "slower": slower if conclusive else None}


def bottleneck(steps):
    """The longest of {step: seconds} with its share of the sum."""
    if not steps or any(not value >= 0 for value in steps.values()):
        raise ValueError("steps need seconds that are not negative")
    total = sum(steps.values())
    name = max(steps, key=steps.get)
    return {"step": name, "seconds": steps[name],
            "share": steps[name] / total if total else None,
            "steps": dict(sorted(steps.items(), key=lambda item: -item[1]))}


def check_results(document):
    """Raise BenchmarkError unless the raw runs support every reported number."""
    if not isinstance(document, dict) or any(
            name not in document for name in RESULT_SECTIONS):
        raise BenchmarkError("results need " + ", ".join(RESULT_SECTIONS))
    for item in document["measurements"]:
        seconds = item.get("seconds") or []
        if len(seconds) < MIN_REPEATS or not item.get("warmup_s"):
            raise BenchmarkError("a measurement lacks raw runs or its warm-up")
        if (item["median_s"], item["min_s"], item["max_s"]) != (
                statistics.median(seconds), min(seconds), max(seconds)):
            raise BenchmarkError("a summary differs from its raw runs")
    for item in document["not_run"].values():
        if item.get("status") != NOT_RUN or not item.get("reason"):
            raise BenchmarkError("NOT RUN needs a reason")
    return document


def save_results(path, document):
    """Check a result document and write it once, outside any Git work tree."""
    path = Path(path).resolve()
    if any((parent / ".git").exists() for parent in path.parents):
        raise ValueError("results must be outside any Git work tree")
    text = json.dumps(check_results(document), sort_keys=True, default=str, indent=1)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, staged = tempfile.mkstemp(prefix=".staging-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as file:
            file.write(text + "\n")
            file.flush()
            os.fsync(file.fileno())
        os.link(staged, path)  # fails if the file exists: raw runs are never replaced
    finally:
        os.unlink(staged)
    return path


def load_results(path):
    return check_results(json.loads(Path(path).read_text("utf-8")))
