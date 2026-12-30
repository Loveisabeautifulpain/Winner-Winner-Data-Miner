"""Reconciliation and benchmarks from Bronze to the dashboard (TASK-014).

Run everything on F014: python -m unittest discover -s benchmarks -p "test_*.py" -v
in the integration runtime. Lines that start with EVIDENCE have the raw runs.

Import from the modules. Only jobs and real016 need PySpark.

repeat      repeat(name, action, output=, repeats=3, warmup=1, observe=, scope=) keeps
            every run and refuses an output that changes between runs.
            compare(factor, base, other) refuses different outputs or scopes.
            spread, percentile (nearest rank), bottleneck, not_run(reason),
            save_results(path, document) and load_results(path). A document has
            environment, measurements and not_run, and lies outside Git.
reconcile   reconcile({layer: {(shard, match_id): facts}}) compares every layer with
            the first one that carries a field. Builders of facts: bronze_facts,
            silver_facts, gold_facts, kafka_facts, session_facts. The last two take
            by_session=True for keys (simulation_id, shard, match_id), which path B
            needs once a match is replayed twice. gold_totals and dashboard_totals
            compare the two pages, which have no match IDs.
dataset     bronze_volume, batch_volume, volume_report, growth, source_rate, variety,
            coverage, and replicate(data_root, output_root, copies, namespace) for
            extra load.
flow        replay_time (ack_per_s is events over elapsed wall time),
            count_deliveries(messages) and throughput(counts, seconds), which keep
            controls out of events_per_s, latency, lag_by_partition,
            committed_batches, uncommitted, keys_by_partition. Pure.
host        environment, source_digest, Usage (CPU, RSS and block I/O of a run),
            read_tasks and task_summary of a Spark event log.
kafka_io    Go publisher, topics, copies to other topics, stop and start of the broker.
jobs        reference_silver and spark_silver with the same scope, scan_events for JSON
            and Parquet, follow(...) for the latency of path B.
f014        The fixture and its oracle.
real016     validate(spark, conn, data_root, work_root) reconciles a Steam snapshot from
            Bronze to the dashboard and returns counts without IDs (TASK-016).
            temporary_database() and evidence_line(report) go with it. Needs PySpark.

Rules: damage is a Decimal with 9 places, rounded half up, and the tolerance is 0. None
is unknown and never 0. Output is compared before speed. A replicated load has its own
namespace and data root. Nothing here states an SLA or that an engine is faster.
Invalid arguments raise ValueError, invalid measurements raise repeat.BenchmarkError.
"""
