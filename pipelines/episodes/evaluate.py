"""Sampling for human labels and the evaluation of both rules against them.

Protocol: docs/testing/test-strategy.md. The output of a rule is never a label.
Without human labels the evaluation says NOT RUN and has no measured value.
"""

import csv
import hashlib
from collections import Counter

from pipelines.episodes.contract import (
    AMBIGUOUS,
    CANDIDATE,
    DISTANT_ONLY,
    LOCKED_VERSIONS,
)
from pipelines.normalize.values import dump_json, parse_instant

NOT_RUN = "NOT RUN"
NOT_AVAILABLE = "N/A"  # denominator 0
YES, NO, UNCERTAIN = "yes", "no", "uncertain"
DEV, HOLDOUT, DIAGNOSTIC = "dev", "holdout", "diagnostic"
SETS = (DEV, HOLDOUT, DIAGNOSTIC)
CONSENSUS = "consensus"  # reviewer of the label agreed on after a discussion
DECISIONS = ("keep", "fix", "narrow")
LABEL_COLUMNS = ("shard", "match_id", "episode_id", "split", "reviewer", "label",
                 "evidence_start_utc", "evidence_end_utc", "notes")
TARGET_EPISODES, TARGET_MATCHES = 50, 10


def draw_sample(episodes, *, seed, size=TARGET_EPISODES, holdout_fraction=0.5):
    """Plan of the episodes to label. The same input and seed give the same plan.

    Whole matches go to dev or holdout. Up to size episodes per side are drawn at
    random whatever the rules concluded. diagnostic has hard cases that are left in
    the dev matches, so it never touches the holdout and is not a measurement.
    """
    if type(seed) is not int or type(size) is not int or size < 1:
        raise ValueError("seed must be an integer and size a positive integer")
    if not 0 < holdout_fraction < 1:
        raise ValueError("holdout_fraction must be between 0 and 1")
    predictions = _predictions(episodes)
    match_of = {row["episode_id"]: (row["shard"], row["match_id"])
                for row in episodes}

    def shuffled(purpose, items):
        return sorted(items, key=lambda item: hashlib.sha256(
            dump_json([seed, purpose, item]).encode()).digest())

    matches = shuffled("split", sorted(set(match_of.values())))
    held = set(matches[:int(len(matches) * holdout_fraction)])
    sets = {}
    for name in (DEV, HOLDOUT):
        pool = sorted(item for item, match in match_of.items()
                      if (match in held) == (name == HOLDOUT))
        sets[name] = shuffled(name, pool)[:size]
    hard = sorted(item for item, match in match_of.items()
                  if match not in held and item not in sets[DEV]
                  and _is_hard(predictions, item))
    sets[DIAGNOSTIC] = shuffled(DIAGNOSTIC, hard)[:size]
    return {
        "seed": seed, "size": size, "holdout_fraction": holdout_fraction,
        "snapshot_ids": sorted({row["snapshot_id"] for row in episodes}),
        "rule_versions": sorted(predictions),
        "matches": {DEV: [list(m) for m in sorted(set(matches) - held)],
                    HOLDOUT: [list(m) for m in sorted(held)]},
        "sets": sets,
        "sizes": {name: {
            "episodes": len(sets[name]),
            "matches": len({match_of[item] for item in sets[name]}),
            "target_episodes": TARGET_EPISODES, "target_matches": TARGET_MATCHES}
            for name in (DEV, HOLDOUT)},
    }


def _is_hard(predictions, item):
    rows = [found[item] for found in predictions.values()]
    return (len({row["label"] for row in rows}) > 1
            or any(row["label"] == AMBIGUOUS or row["reason"] == DISTANT_ONLY
                   for row in rows))


def _predictions(episodes):
    """{rule_version: {episode_id: row}}, every rule on the same episodes."""
    found = {}
    for row in episodes:
        rows = found.setdefault(row["rule_version"], {})
        if row["episode_id"] in rows:
            raise ValueError("episode repeats")
        rows[row["episode_id"]] = row
    if len({frozenset(rows) for rows in found.values()}) > 1:
        raise ValueError("the rules do not share the same episodes")
    return found


def load_labels(path):
    """Rows of a label CSV with exactly LABEL_COLUMNS. Raises ValueError."""
    with open(path, encoding="utf-8", newline="") as file:
        try:
            reader = csv.DictReader(file, strict=True)
            columns, rows = tuple(reader.fieldnames or ()), list(reader)
        except csv.Error:
            raise ValueError("label file is not valid CSV") from None
    if columns != LABEL_COLUMNS:
        raise ValueError("label file has other columns")
    return rows


def _check_labels(labels, plan, match_of):
    split_of = {item: name for name in SETS for item in plan["sets"][name]}
    seen = set()
    for number, row in enumerate(labels, 1):
        problem = None
        key = row["episode_id"], row["reviewer"]
        times = [row[name] for name in ("evidence_start_utc", "evidence_end_utc")]
        if split_of.get(row["episode_id"]) != row["split"] \
                or match_of.get(row["episode_id"]) != (row["shard"],
                                                       row["match_id"]):
            problem = "is not in the sample"
        elif row["label"] not in (YES, NO, UNCERTAIN):
            problem = "has an unknown label"
        elif not row["reviewer"] or row["reviewer"] in plan["rule_versions"]:
            problem = "has no human reviewer"
        elif key in seen:
            problem = "repeats a reviewer"
        elif any(text and parse_instant(text) is None for text in times):
            problem = "has an invalid time"
        if problem:
            raise ValueError(f"label {number} {problem}")
        seen.add(key)


def evaluate(episodes, matches, plan, labels, *, blind_reviewers=(), decision=None):
    """Report of both rules on every set of the plan, never mixed.

    labels are rows as from load_labels. blind_reviewers names the reviewers known
    to have worked without predictions; only their number is reported. decision is
    (keep, fix or narrow, rationale) and is made by people after the measurement.
    Raises ValueError if labels, plan and episodes do not belong together.
    """
    predictions = _predictions(episodes)
    match_of = {row["episode_id"]: (row["shard"], row["match_id"])
                for row in episodes}
    if sorted(predictions) != plan["rule_versions"] or plan["snapshot_ids"] \
            != sorted({row["snapshot_id"] for row in episodes}):
        raise ValueError("the sample was drawn from other episodes")
    if any(item not in match_of for name in SETS for item in plan["sets"][name]):
        raise ValueError("the sample has an unknown episode")
    held = {tuple(match) for match in plan["matches"][HOLDOUT]}
    if any((match_of[item] in held) != (name == HOLDOUT)
           for name in SETS for item in plan["sets"][name]):
        raise ValueError("a match is on both sides of the split")
    _check_labels(labels, plan, match_of)
    if any(row["split"] == HOLDOUT for row in labels) \
            and not set(predictions) <= set(LOCKED_VERSIONS):
        raise ValueError("only locked rule versions may use the holdout")
    if decision is not None and (
            not labels or decision[0] not in DECISIONS or not decision[1]):
        raise ValueError("a decision needs labels, a known choice and a rationale")

    modes = {item: matches[key]["mode"] for item, key in match_of.items()}
    sets = {name: _evaluate_set(
        plan["sets"][name], [row for row in labels if row["split"] == name],
        predictions, modes, match_of, set(blind_reviewers)) for name in SETS}
    limits = [f"{name}_{what}" for name in (DEV, HOLDOUT)
              for what in sets[name].pop("limits")]
    sets[DIAGNOSTIC].pop("limits")
    limits.append("pairing_errors_outside_episodes_not_measured")
    if sets[HOLDOUT]["status"] == NOT_RUN:
        limits.append("no_holdout_measurement")
    report = {
        "status": "MEASURED" if labels else NOT_RUN,
        "reason": None if labels else "no_human_labels",
        "seed": plan["seed"], "holdout_fraction": plan["holdout_fraction"],
        "snapshot_ids": plan["snapshot_ids"],
        "split_matches": {name: len(plan["matches"][name])
                          for name in (DEV, HOLDOUT)},
        "sets": sets,
        "decision": NOT_RUN if not labels else "PENDING",
        "rationale": None,
        "limits": limits,
    }
    if decision is not None:
        report["decision"], report["rationale"] = decision
    return report


def _evaluate_set(items, labels, predictions, modes, match_of, blind):
    given = {}
    for row in labels:
        given.setdefault(row["episode_id"], {})[row["reviewer"]] = row["label"]
    independent = {item: [label for reviewer, label in found.items()
                          if reviewer != CONSENSUS]
                   for item, found in given.items()}
    several = [found for found in independent.values() if len(found) > 1]
    agreed = sum(len(set(found)) == 1 for found in several)
    truth = {}
    for item, found in given.items():
        votes = set(independent[item])
        truth[item] = found.get(CONSENSUS) or (
            votes.pop() if len(votes) == 1 else UNCERTAIN)
    reviewers = {row["reviewer"] for row in labels} - {CONSENSUS}
    counts = Counter(truth.values())
    labelled_matches = len({match_of[item] for item in truth})
    limits = []
    if len(truth) < TARGET_EPISODES or labelled_matches < TARGET_MATCHES:
        limits.append("sample_below_target")
    if labels and len(reviewers & blind) < 2:
        limits.append("fewer_than_two_blind_reviewers")
    if labels and len(several) < len(items):
        limits.append("not_every_episode_labelled_twice")
    return {
        "status": "MEASURED" if labels else NOT_RUN,
        "reason": None if labels else "no_human_labels",
        "episodes": len(items),  # planned
        "matches": len({match_of[item] for item in items}),  # planned
        "labelled": len(truth), "labelled_matches": labelled_matches,
        "reviewers": len(reviewers), "blind_reviewers": len(reviewers & blind),
        "labelled_twice": len(several),
        "agreement": _rate(agreed, len(several)),  # before any discussion
        "yes": counts[YES], "no": counts[NO], "uncertain": counts[UNCERTAIN],
        "rules": {version: measure(truth, rows, modes)
                  for version, rows in sorted(predictions.items())}
        if labels else NOT_RUN,
        "limits": limits,
    }


def _rate(part, whole):
    return part / whole if whole else NOT_AVAILABLE


def measure(truth, rows, modes):
    """Metrics of one rule. truth maps episode_id to yes, no or uncertain.

    TP, FP, TN and FN need a yes or no from people and a conclusion of the rule.
    recall_all divides by every yes, also where the rule abstained.
    """
    counts, errors, cases = Counter(), Counter(), []
    for item in sorted(truth):
        human, row = truth[item], rows[item]
        if human == UNCERTAIN:
            continue
        if row["label"] == AMBIGUOUS:
            kind = "abstained"
        else:
            hit = row["label"] == CANDIDATE
            kind = (("TP" if hit else "FN") if human == YES
                    else ("FP" if hit else "TN"))
        counts[kind] += 1
        counts[human] += 1
        if kind not in ("TP", "TN"):
            errors[modes[item] or "unknown", kind, row["reason"]] += 1
            cases.append({"episode_id": item, "error": kind, "human": human,
                          "reason": row["reason"]})
    tp, fp, tn, fn = (counts[name] for name in ("TP", "FP", "TN", "FN"))
    return {
        "TP": tp, "FP": fp, "TN": tn, "FN": fn, "abstained": counts["abstained"],
        "precision": _rate(tp, tp + fp), "recall": _rate(tp, tp + fn),
        "f1": _rate(2 * tp, 2 * tp + fp + fn),
        "coverage": _rate(tp + fp + tn + fn, counts[YES] + counts[NO]),
        "recall_all": _rate(tp, counts[YES]),
        "errors": [{"mode": mode, "error": kind, "reason": reason, "n": n}
                   for (mode, kind, reason), n in sorted(errors.items())],
        "error_cases": cases,
    }
