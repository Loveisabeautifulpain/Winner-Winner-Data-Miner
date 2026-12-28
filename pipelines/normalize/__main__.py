"""python -m pipelines.normalize --data-root DIR --output DIR

Exit status: 0 all matches normalized, 1 published but some matches failed,
2 nothing published.
"""

import argparse
import sys

from pipelines.normalize.snapshot import SnapshotError, normalize_snapshot
from pipelines.normalize.values import dump_json


def match_key(value):
    shard, separator, match_id = value.partition("/")
    if not separator:
        raise argparse.ArgumentTypeError("want SHARD/MATCH_ID")
    return shard, match_id


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m pipelines.normalize")
    parser.add_argument("--data-root", required=True,
                        help="directory that contains bronze/")
    parser.add_argument("--output", required=True,
                        help="directory for snapshots, outside any Git work tree")
    parser.add_argument("--match", action="append", type=match_key,
                        metavar="SHARD/MATCH_ID",
                        help="repeat to select matches, default all manifests")
    parser.add_argument("--run-id", help="collector run to record as lineage")
    args = parser.parse_args(argv)
    try:
        result = normalize_snapshot(
            args.data_root, args.output, args.match, run_id=args.run_id)
    except (SnapshotError, ValueError, OSError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    failed = result.report["failed_matches"]
    print(dump_json({
        "snapshot_id": result.snapshot_id,
        "path": str(result.path),
        "reused": result.reused,
        "normalized_matches": result.report["normalized_matches"],
        "failed_matches": failed,
    }))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
