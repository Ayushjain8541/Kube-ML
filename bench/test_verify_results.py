import hashlib
from pathlib import Path

import pytest

from bench.metrics import Run
from bench.verify_results import verify_acceptance, verify_results, verify_trial_observations


def test_checksum_valid_partial_campaign_cannot_promote(tmp_path: Path):
    results = tmp_path / 'bench' / 'results'
    trial = results / 'immediate' / 'raw-PriorityOnly-11.json.gz'
    trial.parent.mkdir(parents=True)
    trial.write_bytes(b'one preserved trial')
    (results / 'SHA256SUMS').write_text(
        f'{hashlib.sha256(trial.read_bytes()).hexdigest()}  bench/results/immediate/{trial.name}\n'
    )

    with pytest.raises(ValueError, match='missing registered evidence'):
        verify_results(tmp_path)


def test_supplied_aggregates_without_trial_observations_cannot_promote():
    run = Run('CheckpointAware', 11, 'trace', 'immediate', 'arrivals', 'termination')
    run.metrics = {'waste_cpu_core_s': 80}
    run.urgent_wait_s = {'urgent-a': 10}
    with pytest.raises(ValueError, match='incomplete trial observations'):
        verify_trial_observations(run, {})


def test_live_acceptance_requires_restore_observation():
    sample = {
        'decisions': [{'metric': {'policy': 'CheckpointAware', 'reason': 'PreemptionRequired'}, 'value': [100, '1']}],
        'recoveries': [{'metric': {'__name__': 'kubeml_recovery_duration_seconds_count'}, 'value': [100, '0']}],
    }
    with pytest.raises(ValueError, match='live preemption and recovery'):
        verify_acceptance(sample)
