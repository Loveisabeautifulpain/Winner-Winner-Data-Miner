"""Environment, resource use and Spark task metrics. Linux only, reads /proc.

Usage covers the whole container: Spark, Python, Kafka and PostgreSQL. The services
idle in the same way in every run, so they are a fixed background load.
"""

import hashlib
import json
import os
import platform
import shutil
import threading
from pathlib import Path

from benchmarks.repeat import BenchmarkError, percentile

CGROUP = Path("/sys/fs/cgroup")
PROC = Path("/proc")
UNAVAILABLE = "unavailable"


def _text(path):
    try:
        return Path(path).read_text().strip()
    except (OSError, UnicodeDecodeError):
        return None


def environment(work_root, *, versions=None, cgroup=CGROUP, proc=PROC):
    """Machine, limits and versions. A value that cannot be read is "unavailable"."""
    kernel = platform.release()
    memory = next((int(line.split()[1]) * 1024 for line in
                   (_text(proc / "meminfo") or "").splitlines()
                   if line.startswith("MemTotal:")), UNAVAILABLE)
    model = next((line.partition(":")[2].strip() for line in
                  (_text(proc / "cpuinfo") or "").splitlines()
                  if line.startswith("model name")), UNAVAILABLE)
    disk = shutil.disk_usage(work_root)
    return {
        "os": platform.system(), "kernel": kernel,
        "wsl": "microsoft" in kernel.lower(), "machine": platform.machine(),
        "nodes": 1, "cpu_model": model, "cpu_count": os.cpu_count(),
        "memory_bytes": memory, "work_disk_bytes": disk.total,
        "work_disk_free_bytes": disk.free,
        "limit_cpu_max": _text(cgroup / "cpu.max") or UNAVAILABLE,
        "limit_memory_max": _text(cgroup / "memory.max") or UNAVAILABLE,
        "versions": {"python": platform.python_version(), **(versions or {})}}


def source_digest(root, folders):
    """SHA-256 of the source files, for a copy of the code without Git metadata."""
    digest = hashlib.sha256()
    count = 0
    for folder in sorted(folders):
        for path in sorted((Path(root) / folder).rglob("*")):
            if path.suffix in (".py", ".go", ".sql") and path.is_file():
                digest.update(path.relative_to(root).as_posix().encode() + b"\0")
                digest.update(hashlib.sha256(path.read_bytes()).digest())
                count += 1
    if not count:
        raise BenchmarkError("no source files")
    return {"files": count, "sha256": digest.hexdigest()}


# Resources of a run

def _cpu_seconds(cgroup, proc):
    """(seconds, source). /proc misses processes that ended between two samples."""
    for line in (_text(cgroup / "cpu.stat") or "").splitlines():
        if line.startswith("usage_usec "):
            return int(line.split()[1]) / 1e6, "cgroup"
    ticks = 0
    for path in proc.glob("[0-9]*/stat"):
        fields = (_text(path) or "").rpartition(")")[2].split()
        if len(fields) > 14:
            ticks += sum(map(int, fields[11:15]))  # with children that were waited for
    return ticks / os.sysconf("SC_CLK_TCK"), "proc"


def _io_bytes(cgroup):
    """(read, written) of block devices. tmpfs is memory and never counts."""
    text = _text(cgroup / "io.stat")
    if text is None:
        return None
    found = {"rbytes": 0, "wbytes": 0}
    for item in text.split():
        name, _, value = item.partition("=")
        if name in found:
            found[name] += int(value)
    return found["rbytes"], found["wbytes"]


def _rss_bytes(proc):
    """Sum of resident sets. Shared pages count in every process that has them."""
    pages = 0
    for path in proc.glob("[0-9]*/statm"):
        fields = (_text(path) or "").split()
        if len(fields) > 1:
            pages += int(fields[1])
    return pages * os.sysconf("SC_PAGE_SIZE")


class Usage:
    """Context manager that measures a run. .result is set at the end."""

    def __init__(self, *, interval_s=0.1, cgroup=CGROUP, proc=PROC):
        if not interval_s > 0:
            raise ValueError("interval_s must be positive")
        self.interval_s, self.cgroup, self.proc = interval_s, cgroup, proc
        self.result = None

    def __enter__(self):
        self._peak = _rss_bytes(self.proc)
        self._cpu, self._io = _cpu_seconds(self.cgroup, self.proc), \
            _io_bytes(self.cgroup)
        self._done = threading.Event()
        self._thread = threading.Thread(target=self._sample, daemon=True)
        self._thread.start()
        return self

    def _sample(self):
        while not self._done.wait(self.interval_s):
            self._peak = max(self._peak, _rss_bytes(self.proc))

    def __exit__(self, *_):
        self._done.set()
        self._thread.join()
        cpu, io = _cpu_seconds(self.cgroup, self.proc), _io_bytes(self.cgroup)
        read, written = (None, None) if None in (self._io, io) else (
            io[0] - self._io[0], io[1] - self._io[1])
        self.result = {
            "cpu_s": round(max(cpu[0] - self._cpu[0], 0), 6), "cpu_source": cpu[1],
            "peak_rss_sum_bytes": max(self._peak, _rss_bytes(self.proc)),
            "block_read_bytes": read, "block_write_bytes": written}


# Spark

def read_tasks(lines):
    """Tasks of an uncompressed Spark event log (spark.eventLog.enabled)."""
    tasks = []
    try:
        for line in lines:
            event = json.loads(line)
            if event["Event"] != "SparkListenerTaskEnd" \
                    or event.get("Task Metrics") is None:
                continue
            info, metrics = event["Task Info"], event["Task Metrics"]
            read, write = (metrics.get(name) or {} for name in (
                "Shuffle Read Metrics", "Shuffle Write Metrics"))
            tasks.append({
                "started": info["Launch Time"] / 1000,
                "ended": info["Finish Time"] / 1000,
                "run_ms": metrics["Executor Run Time"],
                "cpu_ms": metrics.get("Executor CPU Time", 0) / 1e6,
                "input_bytes": (metrics.get("Input Metrics") or {}).get(
                    "Bytes Read", 0),
                "output_bytes": (metrics.get("Output Metrics") or {}).get(
                    "Bytes Written", 0),
                "shuffle_read_bytes": read.get("Local Bytes Read", 0)
                + read.get("Remote Bytes Read", 0),
                "shuffle_write_bytes": write.get("Shuffle Bytes Written", 0),
                "spill_bytes": metrics.get("Disk Bytes Spilled", 0)})
    except (ValueError, KeyError, TypeError) as error:
        raise BenchmarkError("the event log is not readable") from error
    return tasks


def task_summary(tasks, started, ended):
    """Tasks that were launched between two epoch seconds.

    task_s sums task time by kind: write tasks wrote files, read tasks only read
    files, process is the rest. These sums run in parallel, so they are no wall time.
    driver_s is the wall time in which no task ran: planning, commits and Python on
    the driver. skew_p95 is the p95 task time over the median, None for a median of 0.
    """
    if not ended >= started:
        raise ValueError("ended is before started")
    # The event log has whole milliseconds.
    found = [task for task in tasks if started - 0.001 <= task["started"] <= ended]
    kinds = {"read": 0.0, "process": 0.0, "write": 0.0}
    for task in found:
        kind = ("write" if task["output_bytes"] else
                "read" if task["input_bytes"] else "process")
        kinds[kind] += task["run_ms"] / 1000
    busy, reached = 0.0, started
    for task in sorted(found, key=lambda task: task["started"]):
        begin, end = max(task["started"], reached), min(task["ended"], ended)
        if end > begin:
            busy += end - begin
            reached = end
    times = [task["run_ms"] for task in found]
    median = percentile(times, 50) if times else None
    return {
        "tasks": len(found), "task_s": kinds,
        "driver_s": max(ended - started - busy, 0.0),
        "cpu_s": sum(task["cpu_ms"] for task in found) / 1000,
        **{name: sum(task[name] for task in found) for name in (
            "input_bytes", "output_bytes", "shuffle_read_bytes",
            "shuffle_write_bytes", "spill_bytes")},
        "task_ms_p50": median, "task_ms_p95": percentile(times, 95) if times else None,
        "skew_p95": percentile(times, 95) / median if median else None}
