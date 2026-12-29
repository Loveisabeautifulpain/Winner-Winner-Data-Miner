"""Kafka to ledger with Structured Streaming."""

import time
from dataclasses import dataclass
from pathlib import Path

from pipelines.normalize.bronze import safe_component
from pipelines.stream.contract import NO_REVIVAL, SCHEMA_VERSION, TOPICS
from pipelines.stream.ledger import Ledger


@dataclass(frozen=True)
class StreamConfig:
    """grace_s, timeout_s and max_offsets_per_trigger are proposed defaults."""

    mode: str  # incremental or simulation
    bootstrap: str  # host:port of the broker
    state_root: str  # outside Git
    data_root: str  # has bronze/
    manifest_dir: str  # has {snapshot_id}.json
    generation: str = "g1"  # use a new one to rebuild from the snapshot
    topic: str = None  # None means the topic of the mode
    max_offsets_per_trigger: int = 1000
    grace_s: float = 300
    timeout_s: float = 900
    revival_rule: str = NO_REVIVAL
    poll_s: float = 1

    def __post_init__(self):
        if self.mode not in TOPICS or not safe_component(self.generation):
            raise ValueError("unknown mode or unsafe generation")
        if type(self.max_offsets_per_trigger) is not int \
                or self.max_offsets_per_trigger < 1 or not self.poll_s > 0:
            raise ValueError("max_offsets_per_trigger and poll_s must be positive")

    @property
    def directory(self):
        """Ledger and checkpoint belong together, by mode, schema, generation."""
        return (Path(self.state_root).resolve() / self.mode
                / f"schema-{SCHEMA_VERSION}" / self.generation)


def open_ledger(config, *, clock=time.time):
    """Ledger of a configuration. Fails while a stream or reader has it open."""
    for directory in (config.directory, *config.directory.parents):
        if (directory / ".git").exists():
            raise ValueError("state_root must be outside any Git work tree")
    return Ledger(config.directory / "ledger.db", config.mode,
                  data_root=config.data_root, manifest_dir=config.manifest_dir,
                  grace_s=config.grace_s, timeout_s=config.timeout_s,
                  revival_rule=config.revival_rule, clock=clock)


def run_stream(spark, config, *, stop=None, clock=time.time, after_write=None):
    """Consume the topic of config until its current end, or until stop is set.

    stop is a threading.Event. Without it the stream ends when it has read what
    was in the topic at the start. after_write(batch_id) is called when a batch
    is durable in the ledger but not yet in the checkpoint; tests raise there.

    An error ends the query and is raised as StreamingQueryException. Calling
    run_stream again continues from the checkpoint. Lost offsets are an error
    too: rebuild from the snapshot with a new generation.
    """
    ledger = open_ledger(config, clock=clock)
    query = None
    try:
        frame = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.bootstrap)
            .option("subscribe", config.topic or TOPICS[config.mode])
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", config.max_offsets_per_trigger)
            .option("failOnDataLoss", "true")
            .option("includeHeaders", "true")
            .load()
            .select("topic", "partition", "offset", "key", "value", "headers"))

        def write(batch, batch_id):
            # At most max_offsets_per_trigger rows reach the driver.
            ledger.process(batch.collect(), batch_id)
            if after_write is not None:
                after_write(batch_id)

        writer = (frame.writeStream.foreachBatch(write)
                  .option("checkpointLocation",
                          str(config.directory / "checkpoint")))
        if stop is None:
            writer = writer.trigger(availableNow=True)
        query = writer.start()
        while not query.awaitTermination(config.poll_s):
            ledger.record_progress(query.recentProgress)
            ledger.sweep()
            if stop is not None and stop.is_set():
                query.stop()
        ledger.sweep()
    finally:
        try:
            if query is not None:
                query.stop()
                ledger.record_progress(query.recentProgress)
        finally:
            ledger.close()
