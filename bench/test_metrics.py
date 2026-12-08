from dataclasses import replace
from hashlib import sha256
from pathlib import Path

import pytest

from bench.metrics import Attempt, Run, Segment, score, step_cost, summarize
from bench.observe import spans


def test_scoring_thresholds():
    assert score(100, 80, [10], [11]) == {"waste": True, "urgent_p95": True}
    assert score(100, 81, [10], [11])["waste"] is False
    assert score(100, 80, [10], [11.01])["urgent_p95"] is False


def test_zero_baseline_and_no_gpu_evidence():
    assert score(0, 0, [0], [0]) == {"waste": "not_evaluable", "urgent_p95": True}
    assert score(0, 0, [0], [0.01])["urgent_p95"] is False
    summary = summarize([])
    assert summary.gpu == "unvalidated"
    assert not summary.comparisons


def test_wasted_segments_and_invalid_trace_comparison():
    attempts = [
        Attempt(0, [Segment(1, 1_000_000_000), Segment(2, 2_000_000_000)]),
        Attempt(1, [Segment(2, 500_000_000), Segment(3, 500_000_000)]),
    ]
    cost = step_cost(attempts, 750, 0, final_step=3)
    assert cost.waste_cpu_core_s == 1.5
    assert cost.useful_cpu_core_s == 1.5
    assert cost.recomputed_steps == 1
    assert cost.waste_gpu_s is None

    baseline = Run("PriorityOnly", 11, "trace", "immediate", "arrivals", "termination", error="failed")
    candidate = replace(baseline, policy="CheckpointAware")
    summary = summarize([baseline, candidate])
    assert summary.runs == [baseline, candidate]
    assert summary.comparisons["CheckpointAware vs PriorityOnly"]["waste"] == "not_evaluable"
    for change in ({"trace_hash": "other"}, {"arrivals_hash": "other"},
                   {"termination_hash": "other"}, {"mode": "cooperative"}):
        with pytest.raises(ValueError):
            summarize([baseline, replace(candidate, **change)])


def test_later_restore_can_invalidate_an_earlier_attempt():
    s = 1_000_000_000
    attempts = [Attempt(0, [Segment(1, s), Segment(2, s)]),
                Attempt(2, [Segment(3, s)]),
                Attempt(1, [Segment(2, s), Segment(3, s)])]
    cost = step_cost(attempts, 1000, 0, final_step=3)
    assert cost.waste_cpu_core_s == 2
    assert cost.useful_cpu_core_s == 3
    assert cost.recomputed_steps == 2
    with pytest.raises(ValueError, match="restore"):
        step_cost([Attempt(1, [Segment(2, s)])], 1000, 0, final_step=2)


def registered_runs(mode):
    trace = Path(__file__).parent / "traces" / "contention.json"
    trace_hash = sha256(trace.read_bytes()).hexdigest()
    policies = ["CheckpointAware", "PriorityOnly"] + (["FIFO"] if mode == "immediate" else [])
    return [
        Run(policy, seed, trace_hash, mode, f"arrivals-{seed}", f"termination-{mode}",
            urgent_wait_s=dict.fromkeys(("urgent-f", "urgent-c", "urgent-a", "urgent-e", "urgent-b", "urgent-d"), 10),
            metrics={"waste_cpu_core_s": 80 if policy == "CheckpointAware" else 100})
        for policy in policies for seed in (43, 11, 37, 19, 29)
    ]


@pytest.mark.parametrize("mode", ["immediate", "cooperative"])
def test_registered_cohort_scores_targets_from_any_working_directory(mode, tmp_path, monkeypatch):
    runs = registered_runs(mode)
    monkeypatch.chdir(tmp_path)
    comparisons = summarize(runs).comparisons
    comparison = comparisons["CheckpointAware vs PriorityOnly"]
    assert comparison["waste"] is True
    assert comparison["urgent_p95"] is True
    if mode == "immediate":
        assert comparisons["FIFO vs PriorityOnly"]["waste"] == "not_evaluable"
        assert comparisons["FIFO vs PriorityOnly"]["candidate_mean_waste_cpu_core_s"] == 100
    assert comparison["urgent_samples_per_policy"] == 30


@pytest.mark.parametrize(("change", "reason"), [
    ("subset", "seed"),
    ("unpaired", "seed"),
    ("extra_seed", "seed"),
    ("missing_fifo", "polic"),
    ("missing_baseline", "polic"),
    ("cooperative_fifo", "polic"),
    ("failed_fifo", "failed"),
    ("missing_waste_evidence", "evidence"),
    ("unregistered_urgent_names", "urgent"),
    ("unpaired_urgent_names", "urgent"),
    ("custom_trace", "trace"),
    ("uncontended", "trace"),
])
def test_ineligible_cohorts_are_described_without_target_results(change, reason):
    runs = registered_runs("immediate")
    if change == "subset":
        runs = [run for run in runs if run.seed == 11]
    elif change == "unpaired":
        runs = [run for run in runs if (run.policy, run.seed) != ("CheckpointAware", 43)]
    elif change == "extra_seed":
        runs += [replace(run, seed=47, arrivals_hash="arrivals-47") for run in runs if run.seed == 43]
    elif change == "missing_fifo":
        runs = [run for run in runs if run.policy != "FIFO"]
    elif change == "missing_baseline":
        runs = [run for run in runs if run.policy != "PriorityOnly"]
    elif change == "cooperative_fifo":
        runs = [replace(run, mode="cooperative") for run in runs]
    elif change == "failed_fifo":
        runs[-1].error = "lost native stop proof"
    elif change == "missing_waste_evidence":
        runs[-1].metrics.clear()
    elif change == "unregistered_urgent_names":
        for run in runs:
            run.urgent_wait_s["urgent-other"] = run.urgent_wait_s.pop("urgent-f")
    elif change == "unpaired_urgent_names":
        del runs[0].urgent_wait_s["urgent-f"]
    elif change == "custom_trace":
        runs = [replace(run, trace_hash="0" * 64) for run in runs]
    elif change == "uncontended":
        trace = Path(__file__).parent / "traces" / "uncontended.json"
        runs = [replace(run, trace_hash=sha256(trace.read_bytes()).hexdigest(), urgent_wait_s={}) for run in runs]

    summary = summarize(runs)
    comparison = summary.comparisons["CheckpointAware vs PriorityOnly"]
    assert comparison["waste"] == comparison["urgent_p95"] == "not_evaluable"
    assert reason in comparison["reason"]
    assert summary.policies["CheckpointAware"]["per_seed"]["waste_cpu_core_s"]["median"] == 80
    if change in {"subset", "custom_trace", "uncontended", "failed_fifo"}:
        assert comparison["baseline_mean_waste_cpu_core_s"] == 100
        assert comparison["candidate_mean_waste_cpu_core_s"] == 80


@pytest.mark.parametrize(("baseline_waste", "baseline_wait", "expected_waste"), [
    (0, 0, "not_evaluable"),
    (99, 9, False),
])
def test_registered_cohort_reports_undefined_and_negative_results(baseline_waste, baseline_wait, expected_waste):
    runs = registered_runs("cooperative")
    for run in runs:
        if run.policy == "PriorityOnly":
            run.metrics["waste_cpu_core_s"] = baseline_waste
            run.urgent_wait_s = dict.fromkeys(run.urgent_wait_s, baseline_wait)
    comparison = summarize(runs).comparisons["CheckpointAware vs PriorityOnly"]
    assert comparison["waste"] == expected_waste
    assert comparison["urgent_p95"] is False


def checkpoint_events(bundle):
    def event(attempt, kind, step, mono, **data):
        return {"attempt": attempt, "podUid": f"pod-{attempt}", "event": kind, "step": step, "monoNs": mono, **data}

    prior = [event(1, "start", 0, 10), event(1, "begin", 1, 20),
             event(1, "step", 1, 30, durationNs=10)]
    if bundle:
        prior.append(event(1, "checkpoint", 1, 40, bundle=bundle, durationNs=5))
    return prior + [event(2, "resume", 1, 10, bundle=[1, 1, "payload"], durationNs=3),
                    event(2, "end", 1, 20)]


@pytest.mark.parametrize("bundle", [[1, 1, "payload"], [1, 1, "wrong-payload"], None])
def test_final_step_restore_needs_matching_earlier_checkpoint_but_no_new_write(bundle):
    attempts = {1: {"permittedAt": "then", "pod": {"uid": "pod-1"}},
                2: {"permittedAt": "now", "pod": {"uid": "pod-2"}}}
    pods = {"pod-1": {"exitCode": 137}, "pod-2": {"exitCode": 0}}
    events = checkpoint_events(bundle)
    if bundle == [1, 1, "payload"]:
        observed, partial, checkpoint_s, recovery_s, recoveries = spans(events, attempts, pods, 1)
        assert observed == [Attempt(0, [Segment(1, 10)]), Attempt(1, [])]
        assert not partial
        assert (checkpoint_s, recovery_s, recoveries) == (5e-9, 3e-9, 1)
    else:
        with pytest.raises(ValueError, match="earlier durable checkpoint"):
            spans(events, attempts, pods, 1)


def test_success_requires_a_checkpoint_at_final_step():
    events = checkpoint_events([1, 1, "payload"])[:4]
    events += [dict(events[1], step=2, monoNs=50), dict(events[2], step=2, monoNs=60),
               dict(events[2], event="end", step=2, monoNs=70)]
    attempts = {1: {"permittedAt": "then", "pod": {"uid": "pod-1"}}}
    with pytest.raises(ValueError, match="final evidence"):
        spans(events, attempts, {"pod-1": {"exitCode": 0}}, 2)
