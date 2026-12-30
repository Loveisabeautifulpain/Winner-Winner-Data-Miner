"""python -m pipelines.episodes {detect,groups,list,timeline,sample,evaluate}

Every command prints JSON, one object per line. Exit status: 0 done, 2 refused.
"""

import argparse
import json
import sys
from pathlib import Path

from pipelines.episodes.contract import LABELS, THIRD_PARTY, EpisodeError, RuleConfig
from pipelines.episodes.evaluate import DECISIONS, draw_sample, evaluate, load_labels
from pipelines.episodes.groups import aggregate, select, timeline
from pipelines.episodes.store import (
    detect_snapshot,
    load_events,
    load_matches,
    load_run,
    open_snapshot,
)
from pipelines.normalize.values import dump_json

_FILTERS = {"shard": "shard", "map": "map", "mode": "mode",
            "phase": "phase_at_start", "rule": "rule_version", "label": "label",
            "match_id": "match_id"}


def _parser():
    parser = argparse.ArgumentParser(prog="python -m pipelines.episodes")
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name, text, run=True):
        found = commands.add_parser(name, help=text)
        found.add_argument("--snapshot", required=True,
                           help="snapshot directory of pipelines.normalize")
        if run:
            found.add_argument("--run", required=True, help="directory of a run")
        return found

    detect = command("detect", "run both rules and publish a run", run=False)
    detect.add_argument("--output", required=True,
                        help="directory for runs, outside any Git work tree")
    detect.add_argument("--gap-s", type=int, default=15, help="dev set only")
    detect.add_argument("--distance-m", type=int, default=100, help="dev set only")
    for name, text in (("groups", "Gold rows of the selected episodes"),
                       ("list", "episodes of a group")):
        found = command(name, text)
        for option in _FILTERS:
            found.add_argument("--" + option.replace("_", "-"),
                               choices=LABELS if option == "label" else None)
    show = command("timeline", "events and evidence of an episode")
    show.add_argument("--episode-id", required=True)
    show.add_argument("--rule", default=THIRD_PARTY)
    show.add_argument("--blind", action="store_true", help="hide the prediction")
    sample = command("sample", "draw the episodes to label")
    sample.add_argument("--seed", type=int, required=True)
    sample.add_argument("--size", type=int, default=50)
    judge = command("evaluate", "compare both rules with human labels")
    judge.add_argument("--sample", required=True, help="output of sample")
    judge.add_argument("--labels", help="label CSV, NOT RUN without it")
    judge.add_argument("--blind-reviewer", action="append", default=[])
    judge.add_argument("--decision", choices=DECISIONS)
    judge.add_argument("--rationale", default="")
    return parser


def _execute(args):
    if args.command == "detect":
        run = detect_snapshot(args.snapshot, args.output,
                              RuleConfig(args.gap_s, args.distance_m))
        return [{"run_id": run.run_id, "path": str(run.path), "reused": run.reused,
                 "counts": run.manifest["counts"]}]
    run = load_run(args.run)
    open_snapshot(args.snapshot, run)
    matches = load_matches(args.snapshot)
    if args.command in ("groups", "list"):
        filters = {column: getattr(args, option)
                   for option, column in _FILTERS.items()
                   if getattr(args, option) is not None}
        rows = select(run.episodes, matches, **filters)
        return aggregate(rows, matches) if args.command == "groups" else rows
    if args.command == "timeline":
        rows = select(run.episodes, matches, episode_id=args.episode_id,
                      rule_version=args.rule)
        if not rows:
            raise EpisodeError("no such episode and rule in this run")
        events = load_events(args.snapshot, rows[0]["shard"], rows[0]["match_id"])
        return [timeline(rows[0], events, gap_s=run.manifest["config"]["gap_s"],
                         blind=args.blind)]
    if args.command == "sample":
        return [draw_sample(run.episodes, seed=args.seed, size=args.size)]
    plan = json.loads(Path(args.sample).read_text("utf-8"))
    return [evaluate(
        run.episodes, matches, plan, load_labels(args.labels) if args.labels else [],
        blind_reviewers=args.blind_reviewer,
        decision=(args.decision, args.rationale) if args.decision else None)]


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        rows = _execute(args)
    except (EpisodeError, ValueError, OSError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    except (KeyError, TypeError):
        print("error: input has another structure", file=sys.stderr)
        return 2
    for row in rows:
        print(dump_json(row))
    return 0


if __name__ == "__main__":
    sys.exit(main())
