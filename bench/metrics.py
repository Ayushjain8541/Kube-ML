"""Scoring for paired, actually observed Kubernetes runs."""

from collections import defaultdict
from dataclasses import dataclass, field
from itertools import chain
from math import ceil
from pathlib import Path
from statistics import mean, median

_TRACE_MANIFEST = Path(__file__).resolve().parent / "traces" / "SHA256SUMS"
REGISTERED_SEEDS = (11, 19, 29, 37, 43)
_REGISTERED_URGENT = {"urgent-a", "urgent-b", "urgent-c", "urgent-d", "urgent-e", "urgent-f"}
REGISTERED_POLICIES = {
    "immediate": ("FIFO", "PriorityOnly", "CheckpointAware"),
    "cooperative": ("PriorityOnly", "CheckpointAware"),
}


@dataclass(frozen=True)
class Segment:
    step: int
    duration_ns: int


@dataclass(frozen=True)
class Attempt:
    restored_step: int
    segments: list[Segment]


@dataclass(frozen=True)
class StepCost:
    waste_cpu_core_s: float
    useful_cpu_core_s: float
    waste_gpu_s: float | None
    useful_gpu_s: float | None
    recomputed_steps: int


def step_cost(attempts: list[Attempt], cpu_milli: int, gpus: int, final_step: int) -> StepCost:
    """Keep only the optimizer updates in the final checkpoint lineage."""
    productive = []
    waste_ns = 0
    high_water = 0
    recomputed = 0
    for attempt in attempts:
        restore = attempt.restored_step
        if not 0 <= restore <= len(productive):
            raise ValueError(f"restore step {restore} is outside the observed lineage")
        while len(productive) > restore:
            waste_ns += productive.pop()
        for segment in attempt.segments:
            if segment.step != len(productive) + 1 or segment.duration_ns <= 0:
                raise ValueError(f"missing or invalid completed segment at step {segment.step}")
            productive.append(segment.duration_ns)
            recomputed += segment.step <= high_water
            high_water = max(high_water, segment.step)
    if len(productive) != final_step:
        raise ValueError(f"observed final lineage has {len(productive)} of {final_step} steps")
    waste, useful = waste_ns / 1e9, sum(productive) / 1e9
    return StepCost(waste * cpu_milli / 1000, useful * cpu_milli / 1000,
                    waste * gpus if gpus else None, useful * gpus if gpus else None, recomputed)


@dataclass
class Run:
    policy: str
    seed: int
    trace_hash: str
    mode: str
    arrivals_hash: str
    termination_hash: str
    error: str | None = None
    urgent_wait_s: dict[str, float] = field(default_factory=dict)
    metrics: dict[str, float | int | None] = field(default_factory=dict)
    gpu_evidence: bool = False
    observations: dict = field(default_factory=dict)


@dataclass(frozen=True)
class Summary:
    runs: list[Run]
    comparisons: dict
    policies: dict
    gpu: str


def percentile(samples, fraction: float) -> float | None:
    """Nearest-rank percentile (including exact zero)."""
    if not samples:
        return None
    return sorted(samples)[ceil(fraction * len(samples)) - 1]


def score(baseline_waste: float, candidate_waste: float, baseline_wait: list[float],
          candidate_wait: list[float]) -> dict:
    return _score_p95(baseline_waste, candidate_waste, percentile(baseline_wait, .95),
                      percentile(candidate_wait, .95))


def _score_p95(baseline_waste, candidate_waste, base_p95, candidate_p95):
    return {
        "waste": "not_evaluable" if baseline_waste == 0 else candidate_waste <= baseline_waste * .8,
        "urgent_p95": "not_evaluable" if base_p95 is None or candidate_p95 is None else
        candidate_p95 <= (base_p95 + base_p95 / 10),
    }


def distribution(values: list[float]) -> dict:
    return {"median": median(values), "min": min(values), "max": max(values)}


def _target_ineligibility(runs, groups):
    if any(run.error is not None for run in runs):
        return "at least one planned run failed; no seeds dropped"

    contention_hash = next(
        checksum for checksum, filename in (line.split() for line in _TRACE_MANIFEST.read_text().splitlines())
        if filename == "bench/traces/contention.json"
    )
    if runs[0].trace_hash != contention_hash:
        return "trace is not the preregistered contention trace"

    mode = runs[0].mode
    expected_policies = REGISTERED_POLICIES.get(mode)
    if expected_policies is None:
        return f"no registered policy matrix for mode {mode}"
    if groups.keys() != set(expected_policies):
        return f"{mode} requires the registered policy matrix: {', '.join(sorted(expected_policies))}"
    if any(group.keys() != set(REGISTERED_SEEDS) for group in groups.values()):
        return f"every policy requires the registered seed set: {list(REGISTERED_SEEDS)}"
    if any(run.urgent_wait_s.keys() != _REGISTERED_URGENT for run in runs):
        return "each run requires exactly the registered urgent jobs"
    if any(run.metrics.get("waste_cpu_core_s") is None for run in runs):
        return "at least one planned run is missing CPU waste evidence"
    return None


def _describe_pair(base, group):
    if not base or base.keys() != group.keys() or any(
        run.error is not None for run in chain(base.values(), group.values())
    ):
        return {}

    stats = {}
    base_waste = [run.metrics.get("waste_cpu_core_s") for run in base.values()]
    candidate_waste = [run.metrics.get("waste_cpu_core_s") for run in group.values()]
    if None not in base_waste and None not in candidate_waste:
        b, c = mean(base_waste), mean(candidate_waste)
        stats.update(baseline_mean_waste_cpu_core_s=b, candidate_mean_waste_cpu_core_s=c,
                     waste_reduction_fraction=(b - c) / b if b else None)
    if all(base[seed].urgent_wait_s.keys() == run.urgent_wait_s.keys() for seed, run in group.items()):
        bw = [wait for run in base.values() for wait in run.urgent_wait_s.values()]
        cw = [wait for run in group.values() for wait in run.urgent_wait_s.values()]
        stats.update(baseline_urgent_p95_s=percentile(bw, .95), candidate_urgent_p95_s=percentile(cw, .95),
                     urgent_samples_per_policy=len(bw))
    return stats


def summarize(runs: list[Run]) -> Summary:
    groups = defaultdict(dict)
    trace_configs = {(r.trace_hash, r.mode, r.termination_hash) for r in runs}
    if len(trace_configs) > 1:
        raise ValueError("trace, mode and termination must match for direct comparisons")
    arrivals = {}
    for run in runs:
        if run.seed in groups[run.policy]:
            raise ValueError(f"duplicate result for {run.policy} seed {run.seed}")
        if arrivals.setdefault(run.seed, run.arrivals_hash) != run.arrivals_hash:
            raise ValueError(f"arrivals differ for seed {run.seed}")
        groups[run.policy][run.seed] = run

    policies = {}
    for name, group in groups.items():
        passed = [run for run in group.values() if run.error is None]
        data = defaultdict(list)
        for run in passed:
            for metric, value in run.metrics.items():
                if value is not None:
                    data[metric].append(value)
        policies[name] = {"passed": len(passed), "failed_seeds": [r.seed for r in group.values() if r.error is not None],
                          "per_seed": {k: distribution(values) for k, values in sorted(data.items())}}

    comparisons = {}
    if runs:
        ineligible = _target_ineligibility(runs, groups)
        base = groups.get("PriorityOnly", {})
        candidates = dict.fromkeys((*groups, "CheckpointAware"))
        candidates.pop("PriorityOnly", None)
        for name in candidates:
            comparison = _describe_pair(base, groups.get(name, {}))
            reason = ineligible if name == "CheckpointAware" else "release targets apply only to CheckpointAware"
            if reason is not None:
                comparison.update(waste="not_evaluable", urgent_p95="not_evaluable", reason=reason)
            else:
                comparison.update(_score_p95(comparison["baseline_mean_waste_cpu_core_s"],
                                             comparison["candidate_mean_waste_cpu_core_s"],
                                             comparison["baseline_urgent_p95_s"],
                                             comparison["candidate_urgent_p95_s"]))
            comparisons[f"{name} vs PriorityOnly"] = comparison
    gpu = "measured" if any(r.gpu_evidence and r.error is None for r in runs) else "unvalidated"
    return Summary(runs, comparisons, policies, gpu)
