"""Go publisher, topics and the disposable broker of the integration runtime."""

import json
import os
import signal
import socket
import subprocess
import time
from pathlib import Path

from benchmarks.repeat import BenchmarkError


def build_publisher(repo_root, target):
    subprocess.run(["go", "build", "-buildvcs=false", "-o", str(target),
                    "./internal/simulator/publisher"],
                   cwd=repo_root, check=True, timeout=600)
    return Path(target)


def start_publisher(binary, mode, match_id, *, data_root, manifest_dir, broker,
                    speed=None, extra=()):
    """Start a session of one Steam match. speed belongs to simulation only."""
    if (mode == "simulation") != (speed is not None):
        raise ValueError("a simulation needs a speed, path A has none")
    command = [str(binary), "--mode", mode, "--match-id", match_id, "--data-dir",
               str(data_root), "--manifest-dir", str(manifest_dir), "--broker", broker,
               *extra]
    if speed is not None:
        command += ["--speed", str(speed)]
    return subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def finish_publisher(process, timeout_s=240):
    """Report of the session. Raises BenchmarkError if it did not complete."""
    try:
        stdout, _ = process.communicate(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        process.kill()
        process.communicate()
        raise BenchmarkError("the publisher did not end in time") from None
    if process.returncode:
        raise BenchmarkError(f"the publisher ended with {process.returncode}")
    return json.loads(stdout)


# Topics

def create_topics(bootstrap, partitions):
    """Create {topic: number of partitions}. An existing topic is an error."""
    from kafka.admin import KafkaAdminClient, NewTopic

    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        admin.create_topics([
            NewTopic(name=topic, num_partitions=count, replication_factor=1)
            for topic, count in partitions.items()])
    finally:
        admin.close()


def read_topic(bootstrap, topic, timeout_s=60):
    """(messages, seconds) of everything in the topic now, without a group.

    seconds runs from the first poll to the last record. Connecting and looking up
    the offsets come before and are not included.
    """
    from kafka import KafkaConsumer, TopicPartition

    deadline = time.monotonic() + timeout_s
    consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    try:
        found = consumer.partitions_for_topic(topic)
        while not found:
            if time.monotonic() > deadline:
                raise BenchmarkError("the topic does not exist")
            time.sleep(0.2)
            found = consumer.partitions_for_topic(topic)
        parts = [TopicPartition(topic, number) for number in sorted(found)]
        consumer.assign(parts)
        begin, end = consumer.beginning_offsets(parts), consumer.end_offsets(parts)
        for part in parts:
            consumer.seek(part, begin[part])
        wanted = sum(end[part] - begin[part] for part in parts)
        messages, started = [], time.perf_counter()
        while len(messages) < wanted:
            if time.monotonic() > deadline:
                raise BenchmarkError(f"read {len(messages)} of {wanted} records")
            for batch in consumer.poll(timeout_ms=500).values():
                messages.extend(batch)
        return messages, time.perf_counter() - started
    finally:
        consumer.close()


def partition_of(key, count):
    """The partition that the Go publisher uses: FNV-1a of the key."""
    if count < 1:
        raise ValueError("count must be positive")
    value = 0x811C9DC5
    for byte in key:
        value = (value ^ byte) * 0x01000193 & 0xFFFFFFFF
    return value % count


def copy_records(bootstrap, messages, topic, partitions):
    """Send messages again with acks=all, in their order within each key."""
    from kafka import KafkaProducer

    producer = KafkaProducer(bootstrap_servers=bootstrap, acks="all",
                             max_in_flight_requests_per_connection=1)
    try:
        sent = [producer.send(topic, value=message.value, key=message.key,
                              headers=list(message.headers),
                              partition=partition_of(message.key, partitions))
                for message in messages]
        for future in sent:
            future.get(timeout=60)
    finally:
        producer.close()
    return len(sent)


# Broker of docker/runtime/offline.py, a child of this process

def stop_broker(timeout_s=60):
    pid = int(os.environ["WWDM_KAFKA_PID"])
    os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if os.waitpid(pid, os.WNOHANG)[0]:
            return
        time.sleep(0.1)
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)


def start_broker(bootstrap, log_path, timeout_s=120):
    """Start the broker again on its old log. Returns seconds until it listens."""
    started = time.monotonic()
    with open(log_path, "ab") as log:
        process = subprocess.Popen(
            [str(Path(os.environ["KAFKA_HOME"]) / "bin/kafka-server-start.sh"),
             os.environ["WWDM_KAFKA_CONFIG"]], stdout=log, stderr=log)
    os.environ["WWDM_KAFKA_PID"] = str(process.pid)
    host, port = bootstrap.rsplit(":", 1)
    while time.monotonic() - started < timeout_s:
        try:
            socket.create_connection((host, int(port)), timeout=1).close()
            return time.monotonic() - started
        except OSError:
            time.sleep(0.2)
    raise BenchmarkError("the broker did not start")
