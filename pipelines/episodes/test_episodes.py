"""Unit tests on synthetic data only (F013)."""

import contextlib
import csv
import io
import json
import os
import tempfile
import unittest
from pathlib import Path

from pipelines.episodes import (
    LABEL_COLUMNS,
    THIRD_PARTY,
    TIME_BASELINE,
    EpisodeError,
    RuleConfig,
    aggregate,
    detect_match,
    detect_snapshot,
    draw_sample,
    evaluate,
    load_events,
    load_labels,
    load_matches,
    load_run,
    select,
    timeline,
)
from pipelines.episodes.__main__ import main
from pipelines.normalize import normalize_snapshot
from pipelines.normalize.test_normalize import (
    A,
    B,
    C,
    D,
    event,
    hit,
    match_document,
    normalize,
    person,
    put_pair,
)

TEAMS = (A, B, C, D)
CANDIDATE, NEGATIVE, AMBIGUOUS = "candidate", "negative", "ambiguous"
END = event("LogMatchEnd", 90)


def prefix():
    return [hit(0, A, B, 0), hit(4, B, A, 30)]


def nowhere(second, attacker, victim):
    return hit(second, attacker, victim, 0,
               victim={"teamId": victim, "accountId": f"account.t{victim}"})


def f013():
    """ID -> (events, [(label, reason, entrant, distance, evidence)] of A-B)."""
    p = prefix()
    quiet = (NEGATIVE, "NO_ENTRY", None, None, [0, 1])
    return {
        "S01": (p + [hit(12, C, B, 90), END],
                [(CANDIDATE, "NEAR_ENTRY", "3", 60.0, [0, 1, 2])]),
        "S02": (p + [event("LogPlayerPosition", 8, character=person(C)), END],
                [quiet]),
        "S03": (p + [hit(20, C, A, 30), END], [quiet]),
        "S04": (p + [hit(19, C, A, 130), END],
                [(CANDIDATE, "NEAR_ENTRY", "3", 100.0, [0, 1, 2])]),
        "S05": (p + [hit(12, C, A, 131), END],
                [(NEGATIVE, "DISTANT_ONLY", "3", 101.0, [0, 1, 2])]),
        "S06": ([hit(0, A, B, 0), hit(2, C, A, 10), hit(4, B, A, 30), END],
                [(AMBIGUOUS, "EARLY_OR_TIED", "3", None, [0, 2, 1])]),
        "S07": (p + [hit(4, C, A, 0), END],
                [(AMBIGUOUS, "EARLY_OR_TIED", "3", None, [0, 1, 2])]),
        "S08": (p + [nowhere(9, C, A), END],
                [(AMBIGUOUS, "MISSING_LOCATION", "3", None, [0, 1, 2])]),
        "S09": (p + [hit(8, C, A, 50), hit(9, D, A, 40), END],
                [(CANDIDATE, "NEAR_ENTRY", "3", 20.0, [0, 1, 2])]),
        "S10": (p + [event("LogPlayerPosition", 6, character=person(C))],
                [(AMBIGUOUS, "TRUNCATED", None, None, [0, 1])]),
        "S11": (p + [hit(19, A, B, 5), hit(35, B, A, 7), END],
                [quiet, (NEGATIVE, "NO_ENTRY", None, None, [3])]),
        "S12": (p + [hit(6, A, A, 30, attacker=person(A, account="account.x")),
                     hit(8, C, A, 30, damageTypeCategory="Damage_BlueZone"), END],
                [quiet]),
        "S13": (p + [hit(10, A, C, 30), END], [quiet]),
        "S14": ([hit(12, C, B, 90), *p, END],
                [(CANDIDATE, "NEAR_ENTRY", "3", 60.0, [1, 2, 0])]),
        "S15": (p + [nowhere(6, C, A), hit(8, D, A, 32), END],
                [(CANDIDATE, "NEAR_ENTRY", "4", 2.0, [0, 1, 3])]),
        "TIE1": (p + [hit(12, C, B, 90), hit(12, D, A, 40), END],
                 [(CANDIDATE, "NEAR_ENTRY", "3", 60.0, [0, 1, 2])]),
        "TIE2": (p + [hit(12, D, A, 40), hit(12, C, B, 90), END],
                 [(CANDIDATE, "NEAR_ENTRY", "4", 10.0, [0, 1, 2])]),
    }


def fixture(root):
    """F013 on Steam, S05 on another map, S01 again as a tournament match.

    Also a duo match, a match with an empty telemetry array and a corrupt pair.
    """
    for name, (events, _) in f013().items():
        if name == "S01":  # last, so that the indices of the fixture stay
            events = events + [event("LogMatchStart", 0)]
            put_pair(root, name, "tournament", events,
                     match_document(name, TEAMS, gameMode="squad"))
        put_pair(root, name, "steam", events, match_document(
            name, TEAMS, gameMode="squad",
            mapName="Savage_Main" if name == "S05" else "Example"))
    put_pair(root, "duo", "steam", prefix() + [END],
             match_document("duo", TEAMS, gameMode="duo"))
    put_pair(root, "empty", "steam", [],
             match_document("empty", TEAMS, gameMode="squad"))
    put_pair(root, "bad", "steam")
    path = Path(root) / "bronze/telemetry/steam/bad.json"
    path.write_bytes(path.read_bytes().replace(b"10", b"11"))


def detect(events, config=RuleConfig(), **attributes):
    document = match_document("m1", TEAMS, **{"gameMode": "squad", **attributes})
    tables = normalize(events, document).tables
    return detect_match(tables["matches"][0], tables["events"], config)


def of_pair(rows, version=THIRD_PARTY, pair=("1", "2")):
    return [row for row in rows if row["rule_version"] == version
            and (row["team_low"], row["team_high"]) == pair]


def outcome(row):
    return (row["label"], row["reason"], row["entrant_team"], row["distance_m"],
            row["evidence_indices"])


class RuleTest(unittest.TestCase):
    def test_f013(self):
        for name, (events, want) in f013().items():
            with self.subTest(name):
                rows, _ = detect(events)
                actual = [outcome(row) for row in of_pair(rows)]
                print(f"\nF013 {name} expected={want} actual={actual}", flush=True)
                self.assertEqual(actual, want)

    def test_baseline_shares_episodes_and_ignores_distance(self):
        for name, (events, _) in f013().items():
            rows, _ = detect(events)
            sides = [[(r["episode_id"], r["start_index"], r["start_at"],
                       r["last_pair_at"], r["phase_at_start"])
                      for r in rows if r["rule_version"] == version]
                     for version in (THIRD_PARTY, TIME_BASELINE)]
            self.assertEqual(sides[0], sides[1], name)
            self.assertEqual(len(set(sides[0])), len(sides[0]), name)
        for name, want in {
                "S05": (CANDIDATE, "TIME_ENTRY", "3", 101.0, [0, 1, 2]),
                "S06": (AMBIGUOUS, "EARLY_OR_TIED", "3", None, [0, 2, 1]),
                "S08": (CANDIDATE, "TIME_ENTRY", "3", None, [0, 1, 2]),
                "S03": (NEGATIVE, "NO_ENTRY", None, None, [0, 1])}.items():
            with self.subTest(name):
                rows, _ = detect(f013()[name][0])
                self.assertEqual(
                    [outcome(r) for r in of_pair(rows, TIME_BASELINE)], [want])

    def test_truncated_goes_before_other_ambiguous_reasons(self):
        # CR-013-01: no LogMatchEnd and no candidate.
        cut = (AMBIGUOUS, "TRUNCATED", None, None)
        early = [hit(0, A, B, 0), hit(2, C, A, 10), hit(4, B, A, 30)]
        no_place = prefix() + [nowhere(9, C, A)]
        near = prefix() + [hit(12, C, B, 90)]
        for events, version, want in (
                (early, THIRD_PARTY, (*cut, [0, 2])),
                (early, TIME_BASELINE, (*cut, [0, 2])),
                (no_place, THIRD_PARTY, (*cut, [0, 1])),
                (near, THIRD_PARTY,
                 (CANDIDATE, "NEAR_ENTRY", "3", 60.0, [0, 1, 2])),
                (near, TIME_BASELINE,
                 (CANDIDATE, "TIME_ENTRY", "3", 60.0, [0, 1, 2]))):
            with self.subTest(version=version, want=want):
                rows, _ = detect(events)
                self.assertEqual([outcome(r) for r in of_pair(rows, version)],
                                 [want])

    def test_gap_and_window_use_every_digit(self):
        late = hit(19, A, B, 0)
        late["_D"] = "2026-12-01T00:00:19.00000000000000000001Z"
        rows, _ = detect(prefix() + [late, END])
        self.assertEqual(len(of_pair(rows)), 2)
        outside = hit(19, C, A, 30)
        outside["_D"] = late["_D"]
        rows, _ = detect(prefix() + [outside, END])
        self.assertEqual(of_pair(rows)[0]["reason"], "NO_ENTRY")

    def test_distance_on_the_threshold_is_exact(self):
        for x, reason in ((130.1, "NEAR_ENTRY"), (130.11, "DISTANT_ONLY")):
            rows, _ = detect([hit(0, A, B, 0), hit(4, B, A, 30.1),
                              hit(9, C, A, x), END])
            self.assertEqual(of_pair(rows)[0]["reason"], reason)

    def test_nearest_pair_hit_is_never_a_later_one(self):
        rows, _ = detect(prefix() + [hit(9, C, A, 200), hit(10, A, B, 200), END])
        self.assertEqual(outcome(of_pair(rows)[0]),
                         (NEGATIVE, "DISTANT_ONLY", "3", 170.0, [0, 1, 2]))

    def test_phase_and_team_order(self):
        teams = (2, 10, 3)
        events = [event("LogPhaseChange", 1, phase=2), hit(2, 10, 2, 0),
                  event("LogPhaseChange", 3, phase=3), hit(4, 2, 10, 0), END]
        tables = normalize(events, match_document(
            "m1", teams, gameMode="squad-fpp")).tables
        rows, _ = detect_match(tables["matches"][0], tables["events"])
        row, = of_pair(rows, pair=("2", "10"))
        self.assertEqual((row["phase_at_start"], row["start_index"]), ("2", 1))

    def test_counts_reconcile_and_scope(self):
        zero = hit(5, A, B, 0, damage=0)
        no_team = hit(5, A, 99, 0)
        _, counts = detect(f013()["S12"][0] + [zero, no_team])
        self.assertEqual(dict(counts), {
            "matches": 1, "matches_eligible": 1, "damage_rows": 6, "combat_hits": 2,
            "damage_excluded:same_team": 1, "damage_excluded:environment": 1,
            "damage_excluded:zero_damage": 1, "damage_excluded:team_unknown": 1})
        rows, counts = detect(prefix(), gameMode="duo")
        self.assertEqual((rows, dict(counts)), ([], {
            "matches": 1, "match_excluded:mode_not_squad": 1, "damage_rows": 2,
            "damage_excluded:match_excluded": 2}))

    def test_other_thresholds_get_other_versions(self):
        config = RuleConfig(gap_s=10, distance_m=150)
        rows, _ = detect(f013()["S05"][0], config)
        self.assertEqual({(r["rule_version"], r["reason"]) for r in rows
                          if r["team_high"] == "2"},
                         {(THIRD_PARTY + "-gap10-dist150", "NEAR_ENTRY"),
                          (TIME_BASELINE + "-gap10", "TIME_ENTRY")})
        for bad in (0, -1, 1.5, True):
            with self.assertRaises(ValueError):
                RuleConfig(gap_s=bad)

    def test_events_of_another_match_are_refused(self):
        tables = normalize(prefix(), match_document(gameMode="squad")).tables
        match = {**tables["matches"][0], "shard": "tournament"}
        with self.assertRaises(ValueError):
            detect_match(match, tables["events"])
        with self.assertRaises(ValueError):
            detect_match(tables["matches"][0], tables["events"] * 2)


class RunTest(unittest.TestCase):
    """One published run, read by every test."""

    @classmethod
    def setUpClass(cls):
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.root = Path(temporary.name)
        fixture(cls.root / "data")
        cls.snapshot = normalize_snapshot(cls.root / "data", cls.root / "silver").path
        cls.run_ = detect_snapshot(cls.snapshot, cls.root / "runs")
        cls.matches = load_matches(cls.snapshot)

    def command(self, *args):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            status = main([args[0], "--snapshot", str(self.snapshot), *args[1:]])
        return status, [json.loads(line) for line in out.getvalue().splitlines()]

    def test_rerun_is_identical(self):
        again = detect_snapshot(self.snapshot, self.root / "runs")
        self.assertTrue(again.reused)
        self.assertEqual((again.run_id, again.episodes, again.statistics),
                         (self.run_.run_id, self.run_.episodes,
                          self.run_.statistics))
        self.assertEqual(load_run(self.run_.path).episodes, self.run_.episodes)
        self.assertEqual(os.listdir(self.root / "runs"), [self.run_.run_id])

    def test_same_match_id_in_two_shards_stays_apart(self):
        rows = [row for row in of_pair(self.run_.episodes)
                if row["match_id"] == "S01"]
        self.assertEqual({row["shard"] for row in rows}, {"steam", "tournament"})
        self.assertEqual(len({row["episode_id"] for row in rows}), 2)
        self.assertEqual({tuple(row["evidence_indices"]) for row in rows},
                         {(0, 1, 2)})

    def test_counts(self):
        counts = self.run_.manifest["counts"]
        self.assertEqual((counts["matches"], counts["matches_eligible"],
                          counts["match_excluded:mode_not_squad"],
                          counts["matches_failed"]), (20, 19, 1, 1))
        self.assertEqual(counts["damage_rows"], counts["combat_hits"] + sum(
            n for name, n in counts.items() if name.startswith("damage_excluded:")))

    def test_gold(self):
        row, = [r for r in self.run_.statistics if r["map"] == "Savage_Main"
                and r["rule_version"] == THIRD_PARTY]
        # A-B is DISTANT_ONLY, C's hit opens an A-C episode without a reply.
        self.assertEqual((row["match_count"], row["episode_count"],
                          row["candidate_count"], row["negative_count"],
                          row["ambiguous_count"], row["candidate_rate"],
                          row["coverage"]), (1, 2, 0, 2, 0, 0.0, 1.0))
        only = [r for r in self.run_.episodes if r["reason"] == "TRUNCATED"]
        row = aggregate(only, self.matches, ("map", "rule_version"))[0]
        self.assertIsNone(row["candidate_rate"])
        self.assertEqual(row["coverage"], 0.0)
        with self.assertRaises(ValueError):
            aggregate(only + only, self.matches)

    def test_group_to_timeline(self):
        rows = select(self.run_.episodes, self.matches, map="Savage_Main",
                      rule_version=THIRD_PARTY, reason="DISTANT_ONLY")
        self.assertEqual(len(rows), 1)
        events = load_events(self.snapshot, "steam", "S05")
        found = timeline(rows[0], events)
        self.assertEqual([(e["event_index"], e["offset_s"], e["role"])
                          for e in found["events"]],
                         [(0, 0.0, "opening"), (1, 4.0, "evidence"),
                          (2, 12.0, "entrant")])
        blind = json.dumps(timeline(rows[0], events, blind=True))
        for word in ("label", "reason", "rule_version", "role", "entrant", "_key"):
            self.assertNotIn(word, blind)
        with self.assertRaises(ValueError):
            timeline(rows[0], events[1:])

    def test_command_line(self):
        run = ("--run", str(self.run_.path))
        status, rows = self.command("groups", *run, "--map", "Savage_Main")
        self.assertEqual((status, len(rows)), (0, 2))
        status, rows = self.command("list", *run, "--match-id", "S14", "--rule",
                                    THIRD_PARTY, "--label", CANDIDATE)
        self.assertEqual((status, [r["evidence_indices"] for r in rows]),
                         (0, [[1, 2, 0]]))
        status, shown = self.command("timeline", *run, "--episode-id",
                                     rows[0]["episode_id"])
        self.assertEqual((status, [e["event_index"] for e in shown[0]["events"]]),
                         (0, [1, 2, 0]))
        self.assertEqual(self.command("timeline", *run, "--episode-id", "x"), (2, []))
        status, plan = self.command("sample", *run, "--seed", "7")
        path = self.root / "plan.json"
        path.write_text(json.dumps(plan[0]))
        status, report = self.command("evaluate", *run, "--sample", str(path))
        self.assertEqual((status, report[0]["status"], report[0]["decision"]),
                         (0, "NOT RUN", "NOT RUN"))

    def test_changed_files_are_refused(self):
        with self.assertRaises(ValueError):
            detect_snapshot(self.snapshot, self.snapshot / "runs")
        for path, read in (
                (self.snapshot / "silver/events.jsonl",
                 lambda: detect_snapshot(self.snapshot, self.root / "other")),
                (self.run_.path / "episodes.jsonl",
                 lambda: load_run(self.run_.path))):
            content = path.read_bytes()
            try:
                path.write_bytes(content + b"\n")
                with self.assertRaises(EpisodeError):
                    read()
            finally:
                path.write_bytes(content)

    # AC3

    def test_sample_is_reproducible_and_split_by_match(self):
        plan = draw_sample(self.run_.episodes, seed=7)
        self.assertEqual(plan, draw_sample(self.run_.episodes[::-1], seed=7))
        self.assertNotEqual(plan["matches"],
                            draw_sample(self.run_.episodes, seed=8)["matches"])
        match_of = {r["episode_id"]: [r["shard"], r["match_id"]]
                    for r in self.run_.episodes}
        for name, side in (("dev", "dev"), ("holdout", "holdout"),
                           ("diagnostic", "dev")):
            for item in plan["sets"][name]:
                self.assertIn(match_of[item], plan["matches"][side])
        small = draw_sample(self.run_.episodes, seed=7, size=2)
        self.assertEqual(len(small["sets"]["dev"]), 2)
        self.assertTrue(small["sets"]["diagnostic"])
        self.assertFalse(set(small["sets"]["dev"])
                         & set(small["sets"]["diagnostic"]))

    def test_without_labels_nothing_is_measured(self):
        plan = draw_sample(self.run_.episodes, seed=7)
        report = evaluate(self.run_.episodes, self.matches, plan, [])
        self.assertEqual((report["status"], report["reason"], report["seed"]),
                         ("NOT RUN", "no_human_labels", 7))
        for found in report["sets"].values():
            self.assertEqual((found["status"], found["rules"], found["reviewers"]),
                             ("NOT RUN", "NOT RUN", 0))
        with self.assertRaises(ValueError):
            evaluate(self.run_.episodes, self.matches, plan, [],
                     decision=("keep", "why"))


# AC4. Synthetic labels test the arithmetic, they are no measurement of the rule.

def prediction(name, label, version, reason="R"):
    return {"shard": "steam", "match_id": "m" + name, "episode_id": name,
            "snapshot_id": "s", "rule_version": version, "label": label,
            "reason": reason}


def label(name, value, reviewer="r1", split="holdout"):
    return dict(zip(LABEL_COLUMNS, (
        "steam", "m" + name, name, split, reviewer, value, "", "", "")))


class EvaluationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        third = {"a": CANDIDATE, "b": CANDIDATE, "c": NEGATIVE, "d": NEGATIVE,
                 "e": AMBIGUOUS, "f": CANDIDATE}
        cls.episodes = [
            prediction(name, value, version)
            for version, values in ((THIRD_PARTY, third),
                                    (TIME_BASELINE, dict.fromkeys(third, AMBIGUOUS)))
            for name, value in values.items()]
        cls.matches = {("steam", "m" + name): {"mode": "squad"} for name in third}
        cls.plan = {
            "seed": 1, "holdout_fraction": 0.5, "snapshot_ids": ["s"],
            "rule_versions": sorted((THIRD_PARTY, TIME_BASELINE)),
            "matches": {"dev": [], "holdout": [["steam", "m" + n] for n in third]},
            "sets": {"dev": [], "holdout": list(third), "diagnostic": []}}
        human = {"a": "yes", "b": "no", "c": "yes", "d": "no", "e": "yes",
                 "f": "yes"}
        cls.labels = [label(name, value) for name, value in human.items()]
        cls.labels += [label(name, "no" if name == "f" else value, "r2")
                       for name, value in human.items()]

    def judge(self, labels=None, **options):
        return evaluate(self.episodes, self.matches, self.plan,
                        self.labels if labels is None else labels, **options)

    def test_metrics_of_both_rules(self):
        report = self.judge(blind_reviewers=("r1",))
        found = report["sets"]["holdout"]
        self.assertEqual((found["yes"], found["no"], found["uncertain"],
                          found["reviewers"], found["blind_reviewers"],
                          found["labelled_twice"], found["agreement"]),
                         (3, 2, 1, 2, 1, 6, 5 / 6))
        rule = found["rules"][THIRD_PARTY]
        self.assertEqual([rule[name] for name in ("TP", "FP", "TN", "FN",
                                                  "abstained")], [1, 1, 1, 1, 1])
        self.assertEqual([rule[name] for name in (
            "precision", "recall", "f1", "coverage", "recall_all")],
            [0.5, 0.5, 0.5, 0.8, 1 / 3])
        self.assertEqual({(e["mode"], e["error"], e["n"]) for e in rule["errors"]},
                         {("squad", "FP", 1), ("squad", "FN", 1),
                          ("squad", "abstained", 1)})
        baseline = found["rules"][TIME_BASELINE]
        self.assertEqual([baseline[name] for name in (
            "precision", "recall", "f1", "coverage", "recall_all", "abstained")],
            ["N/A", "N/A", "N/A", 0.0, 0.0, 5])
        self.assertEqual(report["decision"], "PENDING")
        self.assertIn("holdout_fewer_than_two_blind_reviewers", report["limits"])
        self.assertIn("holdout_sample_below_target", report["limits"])

    def test_sample_size_counts_labels_not_the_plan(self):
        # CR-013-03: 50 planned episodes of 10 matches, i of match i % 10.
        names = [str(number) for number in range(50)]
        match_of = {name: f"m{int(name) % 10}" for name in names}
        episodes = [{**prediction(name, CANDIDATE, version),
                     "match_id": match_of[name]}
                    for version in (THIRD_PARTY, TIME_BASELINE) for name in names]
        keys = sorted({("steam", match) for match in match_of.values()})
        plan = {**self.plan,
                "matches": {"dev": [], "holdout": [list(key) for key in keys]},
                "sets": {"dev": [], "holdout": names, "diagnostic": []}}
        for labelled, matches, below in (
                (names[:1], 1, True), (names[:49], 10, True), (names, 10, False)):
            with self.subTest(labelled=len(labelled)):
                labels = [{**label(name, "yes", reviewer),
                           "match_id": match_of[name]}
                          for name in labelled for reviewer in ("r1", "r2")]
                report = evaluate(episodes, dict.fromkeys(keys, {"mode": "squad"}),
                                  plan, labels)
                found = report["sets"]["holdout"]
                self.assertEqual(
                    (found["episodes"], found["matches"], found["labelled"],
                     found["labelled_matches"]), (50, 10, len(labelled), matches))
                self.assertEqual("holdout_sample_below_target" in report["limits"],
                                 below)

    def test_consensus_and_decision(self):
        report = self.judge(self.labels + [label("f", "yes", "consensus")],
                            decision=("narrow", "synthetic"))
        found = report["sets"]["holdout"]
        self.assertEqual((found["yes"], found["uncertain"], found["agreement"],
                          found["reviewers"]), (4, 0, 5 / 6, 2))
        self.assertEqual((report["decision"], report["rationale"]),
                         ("narrow", "synthetic"))

    def test_wrong_labels_are_refused(self):
        good = self.labels[0]
        for change in ({"label": "candidate"}, {"split": "dev"}, {"match_id": "x"},
                       {"reviewer": THIRD_PARTY}, {"reviewer": ""},
                       {"episode_id": "z"}, {"evidence_start_utc": "noon"}):
            with self.subTest(change), self.assertRaises(ValueError):
                self.judge([{**good, **change}])
        with self.assertRaises(ValueError):
            self.judge([good, good])
        with self.assertRaises(ValueError):
            evaluate(self.episodes[:-1], self.matches, self.plan, self.labels)

    def test_holdout_needs_a_locked_version(self):
        version = THIRD_PARTY + "-gap10"
        rows = [prediction("a", CANDIDATE, version)]
        plan = {**self.plan, "rule_versions": [version],
                "sets": {"dev": [], "holdout": ["a"], "diagnostic": []}}
        with self.assertRaisesRegex(ValueError, "locked"):
            evaluate(rows, self.matches, plan, [label("a", "yes")])

    def test_label_file(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "labels.csv"
            with open(path, "w", encoding="utf-8", newline="") as file:
                writer = csv.DictWriter(file, LABEL_COLUMNS)
                writer.writeheader()
                writer.writerows(self.labels)
            self.assertEqual(load_labels(path), self.labels)
            path.write_text("episode_id,label\na,yes\n")
            with self.assertRaises(ValueError):
                load_labels(path)


if __name__ == "__main__":
    unittest.main()
