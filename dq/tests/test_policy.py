# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The history and trend policies (SPEC-020: G1, G3, G4 and G7).

Each policy is asked what it answers for the histories the spec names -- a
fresh and a stale dataset, an unchanged and a changed volume, a first and a
repeated failure, a series with an outlier and a flat one -- and for the
histories that let it judge nothing. A history here is prepared by hand
(``history_support.py``): what a policy reads is the port, and what fills
the port is ``test_history.py``'s to check.
"""

from datetime import timedelta

import pytest
from pyhocon import ConfigFactory

from dq.exceptions import ConfigurationError
from dq.history import number_at
from dq.policy import (
    LEVELS,
    NO_BASELINE,
    NO_HISTORY,
    NOT_ENOUGH_HISTORY,
    NO_SPREAD,
    PREVIOUS_IS_ZERO,
    CurrentRun,
    Freshness,
    Policy,
    evaluate_policies,
    policies_from_config,
    policy_problems,
)
from dq.policy.config import duration_millis, read_policies
from dq.policy.detectors import DETECTORS, Judgement, detector_named
from dq.tests.history_support import (
    DAY,
    HOUR,
    MINUTE,
    NOW,
    ROWS,
    SECOND,
    History,
    a_run,
    an_outcome,
    rows,
)
from dq.validate import validate_config_document


def one(kind, **settings) -> Policy:
    """Return the one policy an entry configures."""
    (policy,), problems = read_policies([{"policy": kind, **settings}])
    assert problems == (), problems
    return policy


def judged(kind, outcomes, history, **settings):
    """Return ``{label: outcome}`` for one policy over the run's outcomes."""
    found = evaluate_policies(
        (one(kind, **settings),), outcomes, run_key=NOW, history=history
    )
    return {outcome["check"]: outcome for outcome in found}


def a_series(values):
    """Return a history where each earlier run carried one number of rows."""
    return History(
        *(
            a_run(NOW - step * MINUTE, rows=value)
            for step, value in enumerate(values, 1)
        )
    )


def outlier(value, series, **settings):
    found = judged(
        "outlier",
        [rows(value)],
        a_series(series),
        check="rows",
        metric=ROWS,
        **settings,
    )["outlier:rows"]
    return found


# ---------------------------------------------------------------------- G1


def test_a_fresh_dataset_passes_and_a_stale_one_fails():
    fresh = judged("freshness", [rows(100)], History(a_run(NOW - HOUR)), max_age="2h")[
        "freshness"
    ]
    assert fresh["success"] is True
    assert fresh["details"] == {
        "criticality": "warn",
        "origin": {"policy": "freshness"},
        "age_millis": HOUR,
        "max_age_millis": 2 * HOUR,
        "previous_run": NOW - HOUR,
    }

    stale = judged(
        "freshness", [rows(100)], History(a_run(NOW - 3 * HOUR)), max_age="2h"
    )["freshness"]
    assert (stale["success"], stale["details"]["age_millis"]) == (False, 3 * HOUR)


def test_freshness_counts_from_the_last_run_that_passed_not_the_last_run():
    """A run whose gate failed says nothing about when the dataset last
    passed: the one before it does."""
    history = History(a_run(NOW - 5 * HOUR), a_run(NOW - HOUR, passed=False))
    within = judged("freshness", [rows(100)], history, max_age="6h")["freshness"]
    assert (within["success"], within["details"]["previous_run"]) == (
        True,
        NOW - 5 * HOUR,
    )
    # An hour by the failed run, five by the passing one: the bound sees five.
    beyond = judged("freshness", [rows(100)], history, max_age="2h")["freshness"]
    assert (beyond["success"], beyond["details"]["age_millis"]) == (False, 5 * HOUR)


@pytest.mark.parametrize(
    ("value", "settings", "success", "measured"),
    [
        (100, {"max_ratio": 0.5}, True, {"ratio": 0.0, "delta": 0}),
        (160, {"max_ratio": 0.5}, False, {"ratio": 0.6, "delta": 60}),
        (150, {"max_ratio": 0.5}, True, {"ratio": 0.5, "delta": 50}),
        (40, {"max_ratio": 0.5}, False, {"ratio": 0.6, "delta": -60}),
        (100, {"max_delta": 50}, True, {"delta": 0}),
        (151, {"max_delta": 50}, False, {"delta": 51}),
        (150, {"max_delta": 50}, True, {"delta": 50}),
    ],
    ids=[
        "unchanged",
        "grown-past-a-ratio",
        "grown-to-a-ratio",
        "shrunk-past-a-ratio",
        "unchanged-by-a-difference",
        "moved-past-a-difference",
        "moved-to-a-difference",
    ],
)
def test_volume_change_names_what_changed_and_by_how_much(
    value, settings, success, measured
):
    history = History(a_run(NOW - HOUR, rows=100))
    found = judged(
        "volume_change", [rows(value)], history, check="rows", metric=ROWS, **settings
    )["volume_change:rows"]
    assert found["success"] is success
    details = found["details"]
    assert (details["value"], details["previous_value"]) == (value, 100)
    assert details["previous_run"] == NOW - HOUR
    assert {key: details[key] for key in measured} == measured
    assert ("max_ratio" in details) == ("max_ratio" in settings)


def test_volume_change_skips_a_ratio_against_zero():
    history = History(a_run(NOW - HOUR, rows=0))
    found = judged(
        "volume_change", [rows(100)], history, check="rows", metric=ROWS, max_ratio=0.5
    )["volume_change:rows"]
    assert (found["success"], found["details"]["skipped"]) == (True, PREVIOUS_IS_ZERO)


def test_volume_change_reads_the_latest_run_that_carried_the_number():
    """A run in between carried the check and no number: the series ends
    there, and the one before it is not 'previous'."""
    history = History(
        a_run(NOW - MINUTE, rows=(True, {"observed": {}})),
        a_run(NOW - 2 * MINUTE, rows=100),
    )
    found = judged(
        "volume_change", [rows(100)], history, check="rows", metric=ROWS, max_ratio=0.5
    )["volume_change:rows"]
    assert (found["success"], found["details"]["skipped"]) == (True, NO_BASELINE)


def test_a_first_failure_is_reported_and_a_repeated_one_is_not():
    passing = History(a_run(NOW - HOUR, rows=True), a_run(NOW - 2 * HOUR, rows=True))
    failing = [rows(3, success=False)]

    first = judged("new_failure", failing, passing, runs=5)
    assert list(first) == ["new_failure:rows"]
    outcome = first["new_failure:rows"]
    assert outcome["success"] is False
    assert outcome["details"] == {
        "criticality": "warn",
        "origin": {"policy": "new_failure"},
        "check": "rows",
        "runs": 5,
        "earlier_runs": 2,
        "earlier_run_keys": [NOW - HOUR, NOW - 2 * HOUR],
    }

    repeated = History(a_run(NOW - HOUR, rows=True), a_run(NOW - 2 * HOUR, rows=False))
    assert judged("new_failure", failing, repeated, runs=5) == {}
    # A check that passes now is no failure, new or not.
    assert judged("new_failure", [rows(3)], passing, runs=5) == {}


def test_a_first_failure_is_judged_over_the_runs_the_entry_names():
    """It failed six runs ago and passed ever since: a first failure in the
    last five, and a repeated one in the last seven."""
    history = History(
        *(a_run(NOW - step * MINUTE, rows=step != 6) for step in range(1, 8))
    )
    failing = [rows(3, success=False)]
    assert list(judged("new_failure", failing, history, runs=5)) == ["new_failure:rows"]
    assert judged("new_failure", failing, history, runs=7) == {}


def test_new_failure_judges_each_failed_check_and_skips_one_with_no_history():
    found = judged(
        "new_failure",
        [rows(3, success=False), an_outcome("late", False), an_outcome("fine", True)],
        History(a_run(NOW - HOUR, rows=True)),
    )
    assert sorted(found) == ["new_failure:late", "new_failure:rows"]
    assert found["new_failure:rows"]["success"] is False
    late = found["new_failure:late"]
    assert (late["success"], late["details"]["skipped"]) == (True, NO_BASELINE)


# ---------------------------------------------------------------------- G3


AROUND_HUNDRED = [100, 102, 98, 101, 99, 100, 103, 97]


@pytest.mark.parametrize("detector", sorted(DETECTORS))
def test_each_detector_flags_a_series_with_a_known_outlier(detector):
    found = outlier(1000, AROUND_HUNDRED, detector=detector)
    assert found["success"] is False, detector
    assert (found["details"]["detector"], found["details"]["points"]) == (
        detector,
        len(AROUND_HUNDRED),
    )


@pytest.mark.parametrize("detector", sorted(DETECTORS))
def test_each_detector_passes_a_value_inside_the_series(detector):
    found = outlier(100, AROUND_HUNDRED, detector=detector)
    assert (found["success"], "skipped" in found["details"]) == (True, False)


@pytest.mark.parametrize("detector", ["z_score", "robust_z_score"])
@pytest.mark.parametrize("value", [100, 101])
def test_a_flat_series_is_not_judged_by_a_score(detector, value):
    """Every value equal: there is no spread to stand out of, and a division
    by zero is not a finding."""
    found = outlier(value, [100] * 8, detector=detector)
    assert (found["success"], found["details"]["skipped"]) == (True, NO_SPREAD)


def test_a_flat_series_is_judged_by_its_range():
    assert outlier(100, [100, 100], detector="rolling_range")["success"] is True
    assert outlier(101, [100, 100], detector="rolling_range")["success"] is False


def test_a_score_says_how_far_out_and_its_threshold():
    found = outlier(1000, AROUND_HUNDRED, detector="z_score", threshold=4)
    assert found["details"]["threshold"] == 4
    assert found["details"]["score"] > 4
    assert (
        outlier(1000, AROUND_HUNDRED, detector="z_score")["details"]["threshold"] == 3.0
    )


def test_the_median_stands_put_where_the_mean_is_pulled_towards_an_outlier():
    """The history holds one outlier of its own. It drags the mean and the
    standard deviation after it, and a value far from the rest scores
    almost nothing; the median and its absolute deviation do not move."""
    history = a_series(AROUND_HUNDRED + [1000])
    found = judged(
        "outlier",
        [rows(300)],
        history,
        check="rows",
        metric=ROWS,
        detector="z_score",
        threshold=0.5,
    )["outlier:rows"]
    assert found["success"] is True
    assert found["details"]["score"] == pytest.approx(1 / 3, abs=1e-3)
    robust = judged(
        "outlier",
        [rows(300)],
        history,
        check="rows",
        metric=ROWS,
        detector="robust_z_score",
        threshold=3.5,
    )["outlier:rows"]
    assert (robust["success"], robust["details"]["score"]) == (False, 67.45)


def test_a_range_takes_no_threshold_and_says_no_score():
    _policies, problems = read_policies(
        [
            {
                "policy": "outlier",
                "check": "rows",
                "metric": ROWS,
                "detector": "rolling_range",
                "threshold": 3,
            }
        ]
    )
    assert problems == (
        "Policy 0: 'rolling_range' takes no 'threshold': a value outside the range "
        "of the window is flagged",
    )
    details = outlier(1000, AROUND_HUNDRED, detector="rolling_range")["details"]
    assert "score" not in details and "threshold" not in details


def test_detectors_say_how_many_values_they_need_and_what_threshold():
    assert {name: detector.needs for name, detector in DETECTORS.items()} == {
        "z_score": 8,
        "robust_z_score": 8,
        "rolling_range": 2,
    }
    assert detector_named("z_score", None).threshold == 3.0
    assert detector_named("robust_z_score", None).threshold == 3.5
    assert detector_named("z_score", 2.5).threshold == 2.5
    assert Judgement(True, 2.0).spread is True


def test_an_outlier_is_not_judged_on_less_than_the_detector_needs():
    found = outlier(1000, AROUND_HUNDRED[:7])
    assert (found["success"], found["details"]["skipped"]) == (
        True,
        NOT_ENOUGH_HISTORY,
    )
    assert found["details"]["points"] == 7


def test_the_window_bounds_the_series_a_detector_is_shown():
    """Thirty runs at a thousand, then thirty at a hundred: the detector is
    shown the latest ten only, and a hundred is outside their range."""
    history = a_series([1000] * 30 + [100] * 30)
    found = judged(
        "outlier",
        [rows(100)],
        history,
        check="rows",
        metric=ROWS,
        detector="rolling_range",
        window=10,
    )["outlier:rows"]
    assert (found["success"], found["details"]["points"]) == (False, 10)


# ---------------------------------------------------------------------- G4


SETTINGS = {
    "freshness": {"max_age": "1h"},
    "volume_change": {"check": "rows", "metric": ROWS, "max_ratio": 0.5},
    "new_failure": {},
    "outlier": {"check": "rows", "metric": ROWS},
}


@pytest.mark.parametrize("kind", sorted(SETTINGS))
def test_an_empty_history_yields_a_skipped_outcome_and_never_a_failure(kind):
    found = judged(kind, [rows(100, success=False)], History(), **SETTINGS[kind])
    assert found, kind
    for outcome in found.values():
        assert outcome["success"] is True
        assert outcome["details"]["skipped"] == (
            NOT_ENOUGH_HISTORY if kind == "outlier" else NO_BASELINE
        )
        assert outcome["details"]["origin"] == {"policy": kind}
        assert outcome["details"]["criticality"] == "warn"


@pytest.mark.parametrize("kind", sorted(SETTINGS))
def test_nothing_any_policy_skips_can_fail(kind):
    """Over every history that lets a policy judge only partly: each outcome
    it skips is a pass."""
    histories = [
        History(),
        History(a_run(NOW - HOUR, rows=0)),
        History(a_run(NOW - HOUR, rows=100)),
        a_series([100] * 8),
        a_series(AROUND_HUNDRED[:3]),
    ]
    run = CurrentRun(NOW, (rows(100, success=False),))
    for history in histories:
        for outcome in one(kind, **SETTINGS[kind]).evaluate(run, history):
            if "skipped" in outcome["details"]:
                assert outcome["success"] is True, (kind, history, outcome)


# ------------------------------------------------------- what is refused (G7)


@pytest.mark.parametrize(
    ("outcome", "message"),
    [
        (an_outcome("other", True), "this run has no outcome with that label"),
        (an_outcome("rows", True, observed={}), "carries no number there"),
        (an_outcome("rows", True, observed={"numerator": "many"}), "no number"),
        (an_outcome("rows", True, observed={"numerator": True}), "no number"),
    ],
    ids=["no-such-check", "no-such-path", "text-where-a-number-should-be", "a-boolean"],
)
@pytest.mark.parametrize("kind", ["volume_change", "outlier"])
def test_a_number_the_run_does_not_carry_refuses_the_run(outcome, message, kind):
    """The pack promised the policy a number and the evidence lacks it: the
    run is refused, not judged without it."""
    settings = {"max_ratio": 0.5} if kind == "volume_change" else {}
    with pytest.raises(ConfigurationError, match=message):
        judged(kind, [outcome], History(), check="rows", metric=ROWS, **settings)


def test_number_at_reads_a_path_and_refuses_what_is_not_a_number():
    details = {"observed": {"numerator": 12}, "flag": True, "text": "12"}
    assert number_at(details, "observed.numerator") == 12
    assert number_at(details, "flag") is None
    assert number_at(details, "text") is None
    assert number_at(details, "observed") is None
    assert number_at(details, "no.such.path") is None


def test_a_policy_named_where_no_history_can_be_read_is_refused():
    with pytest.raises(ConfigurationError, match="configure a repository that keeps"):
        evaluate_policies(
            (one("freshness", max_age="1h"),),
            [rows(100)],
            run_key=NOW,
            history=None,
        )
    assert "'freshness'" in NO_HISTORY.format(names="'freshness'")
    assert evaluate_policies((), [rows(100)], run_key=NOW, history=None) == ()


def test_a_policy_reports_under_no_label_a_rule_reports_under():
    with pytest.raises(ConfigurationError, match="'freshness'.*give it a `name`"):
        evaluate_policies(
            (one("freshness", max_age="1h"),),
            [an_outcome("freshness", True)],
            run_key=NOW,
            history=History(),
        )


def test_two_policies_do_not_report_under_one_label():
    policies, problems = read_policies(
        [
            {
                "policy": "volume_change",
                "check": "rows",
                "metric": ROWS,
                "max_delta": 1,
            },
            {
                "policy": "volume_change",
                "check": "rows",
                "metric": ROWS,
                "max_ratio": 1,
            },
        ]
    )
    assert len(policies) == 2  # both are well formed; their labels are not
    assert problems == (
        "Policy 1: reports under the label 'volume_change:rows', which policy 0 "
        "reports under too: give one of them a 'name'",
    )


def test_policies_are_judged_in_the_order_configured_after_the_rules():
    pack = ConfigFactory.parse_string("""
        dqframework { policies = [
          { policy = new_failure }
          { policy = freshness, max_age = 1h }
        ] }
        """)
    found = evaluate_policies(
        policies_from_config(pack),
        [rows(3, success=False)],
        run_key=NOW,
        history=History(a_run(NOW - MINUTE, rows=True)),
    )
    assert [outcome["check"] for outcome in found] == [
        "new_failure:rows",
        "freshness",
    ]


# ------------------------------------------------------------ the configuration


@pytest.mark.parametrize(
    ("entry", "problem"),
    [
        ("freshness", "must be a mapping with a 'policy' key"),
        (
            {"policy": "trend"},
            "'policy' must be one of 'freshness', 'new_failure', 'outlier', "
            "'volume_change', not 'trend'",
        ),
        ({"policy": "freshness"}, "'freshness' requires 'max_age'"),
        ({"policy": "freshness", "max_age": "1h", "runs": 3}, "takes no 'runs'"),
        ({"policy": "freshness", "max_age": "soon"}, "not 'soon'"),
        ({"policy": "freshness", "max_age": 0}, "not 0"),
        ({"policy": "freshness", "max_age": "1.5h"}, "not '1.5h'"),
        ({"policy": "volume_change", "check": "rows", "metric": ROWS}, "needs a bound"),
        (
            {
                "policy": "volume_change",
                "check": "rows",
                "metric": ROWS,
                "max_delta": 1,
                "max_ratio": 1,
            },
            "one bound, not both",
        ),
        (
            {
                "policy": "volume_change",
                "check": "rows",
                "metric": ROWS,
                "max_ratio": -1,
            },
            "'max_ratio' must be a number that is not negative",
        ),
        (
            {"policy": "volume_change", "check": "", "metric": ROWS, "max_ratio": 1},
            "'check' must be a non-empty string",
        ),
        (
            {"policy": "new_failure", "runs": 0},
            "'runs' must be a count of runs, 1 or more",
        ),
        (
            {"policy": "outlier", "check": "rows", "metric": ROWS, "detector": "magic"},
            "'detector' must be one of",
        ),
        (
            {"policy": "outlier", "check": "rows", "metric": ROWS, "window": 4},
            "'window' must be a count of runs, 8 or more for 'z_score'",
        ),
        (
            {"policy": "outlier", "check": "rows", "metric": ROWS, "threshold": 0},
            "'threshold' must be a number above zero",
        ),
        (
            {"policy": "freshness", "max_age": "1h", "level": "info"},
            "'level' must be one of 'error', 'warn'",
        ),
        (
            {"policy": "freshness", "max_age": "1h", "name": " "},
            "'name' must be a non-empty string",
        ),
    ],
)
def test_what_a_policy_entry_gets_wrong_is_named(entry, problem):
    _policies, problems = read_policies([entry])
    assert len(problems) == 1 and problems[0].startswith("Policy 0: "), problems
    assert problem in problems[0]


def test_every_problem_of_every_entry_is_reported_at_once():
    _policies, problems = read_policies(
        [{"policy": "freshness"}, {"policy": "new_failure", "runs": 0}, "nope"]
    )
    assert [problem.split(":")[0] for problem in problems] == [
        "Policy 0",
        "Policy 1",
        "Policy 2",
    ]


def test_policies_read_from_a_pack_with_their_labels_and_levels():
    pack = ConfigFactory.parse_string("""
        dqframework { policies = [
          { policy = freshness, max_age = 24h }
          { policy = volume_change, check = rows, metric = "observed.numerator", max_delta = 50 }
          { policy = volume_change, check = rows, metric = "observed.numerator", max_ratio = 0.5, name = ratio, level = error }
          { policy = new_failure, runs = 7 }
          { policy = outlier, check = rows, metric = "observed.numerator", detector = robust_z_score, window = 10 }
        ] }
        """)
    policies = policies_from_config(pack)
    assert [
        (type(policy).__name__, policy.label, policy.level) for policy in policies
    ] == [
        ("Freshness", "freshness", "warn"),
        ("VolumeChange", "volume_change:rows", "warn"),
        ("VolumeChange", "ratio", "error"),
        ("NewFailure", "new_failure", "warn"),
        ("Outlier", "outlier:rows", "warn"),
    ]
    assert policies[0].max_age == DAY
    assert (policies[1].max_delta, policies[1].max_ratio) == (50, None)
    assert (policies[2].max_delta, policies[2].max_ratio) == (None, 0.5)
    assert policies[3].runs == 7
    assert (policies[4].window, policies[4].detector.name) == (10, "robust_z_score")
    assert repr(policies[0]) == "Freshness('freshness', 'warn')"


def test_a_pack_naming_no_policy_has_none_and_a_bad_one_is_refused():
    assert policies_from_config(ConfigFactory.parse_string("dqframework {}")) == ()
    with pytest.raises(ConfigurationError, match=r"^Policy 0: 'freshness' requires"):
        policies_from_config(
            ConfigFactory.parse_string(
                "dqframework { policies = [{ policy = freshness }] }"
            )
        )
    assert policy_problems(
        ConfigFactory.parse_string("dqframework { policies = nope }")
    ) == ["dqframework.policies must be a list of policies, each with a 'policy' key"]


def test_an_age_is_read_as_it_is_written_in_each_format():
    """In HOCON an unquoted age is never text: pyhocon makes it a duration,
    a ``timedelta`` where its date library is absent and a ``relativedelta``
    where pyspark brought one. In YAML and in JSON it is text."""
    import yaml

    for text, millis in (
        ("24h", DAY),
        ("90m", 90 * MINUTE),
        ("7d", 7 * DAY),
        ("30s", 30 * SECOND),
        ("500ms", 500),
        ("2w", 14 * DAY),
        ("1000", 1000),
        ('"24h"', DAY),
    ):
        value = ConfigFactory.parse_string(f"max_age = {text}")["max_age"]
        assert duration_millis(value) == millis, text
    assert duration_millis(yaml.safe_load("max_age: 24h")["max_age"]) == DAY
    assert duration_millis(timedelta(hours=1)) == HOUR
    assert duration_millis(timedelta(microseconds=1500)) is None
    for not_an_age in (0, -5, 1.5, True, "soon", "24H", None, "1h!", [1]):
        assert duration_millis(not_an_age) is None, not_an_age


def test_an_age_pyhocon_made_with_its_date_library_is_read_also():
    """Where pyspark is installed it brings python-dateutil, and pyhocon
    makes a ``relativedelta`` of an age over a day. A month and a year have
    no one length, and are not ages here."""
    relativedelta = pytest.importorskip(
        "dateutil.relativedelta", reason="pyhocon makes a relativedelta only here"
    ).relativedelta
    assert duration_millis(relativedelta(hours=90)) == 90 * HOUR
    assert duration_millis(relativedelta(days=7)) == 7 * DAY
    assert duration_millis(relativedelta(months=1)) is None
    assert duration_millis(relativedelta(years=1)) is None


def test_the_levels_are_the_two_a_gate_knows():
    assert LEVELS == ("warn", "error")
    assert isinstance(Freshness("f", "warn", max_age=1), Policy)


def test_dq_validate_reports_a_bad_policy_in_a_stage_of_its_own(tmp_path):
    """After the rules are clean: a problem in the rules is reported alone."""
    good_rule = (
        "{ engine = deequ, checks = [{ constraint = isComplete, column = id }] }"
    )
    for name, (rules, expected, alone) in {
        "bad-policy.conf": (
            good_rule,
            "Policy 0: 'freshness' requires 'max_age'",
            False,
        ),
        "bad-rule.conf": ("{ engine = deequ }", "non-empty 'checks' payload", True),
    }.items():
        path = tmp_path / name
        # One key a line: pyhocon reads several on one as a parse error.
        path.write_text(
            "dqframework {\n  dqrules = ["
            + rules
            + "]\n  policies = [{ policy = freshness }]\n}\n",
            encoding="utf-8",
        )
        found = validate_config_document(str(path), report=False).errors
        assert any(expected in error for error in found), found
        if alone:
            assert not any("Policy" in error for error in found), found
