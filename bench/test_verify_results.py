from copy import deepcopy
import gzip
import hashlib
import json
from pathlib import Path

import pytest

from bench import verify_results as gate
from bench.metrics import Run
from bench.observe import derive
from bench.run import digest, manifest, source_provenance, write_summary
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
        verify_trial_observations(run, {}, [], {}, set())


def test_live_acceptance_requires_restore_observation():
    sample = {
        'decisions': [{'metric': {'policy': 'CheckpointAware', 'reason': 'PreemptionRequired'}, 'value': [100, '1']}],
        'recoveries': [{'metric': {'__name__': 'kubeml_recovery_duration_seconds_count'}, 'value': [100, '0']}],
    }
    with pytest.raises(ValueError, match='live preemption and recovery'):
        verify_acceptance(sample)


@pytest.fixture
def campaign(tmp_path, monkeypatch):
    policies = ('PriorityOnly', 'CheckpointAware')
    monkeypatch.setattr(gate, 'CAMPAIGNS', {'immediate': ('tiny', 'immediate', policies)})
    monkeypatch.setattr(gate, 'REGISTERED_SEEDS', (11, 19))
    pool = {'cpuMilli': 1000, 'memoryBytes': 1048576, 'gpus': 0}
    job = dict(name='urgent', at=0, priority=100, steps=1, stepDelayMs=0, checkpointEvery=1,
               stale=False, resources=pool)
    trace = dict(pool=pool, queue={'backfill': False}, checkpoint={}, maxCrashRetries=0, maxPlacementRetries=0,
                 termination=dict(immediateGraceSeconds=0, graceExpiry='UseLastCommitted', nativePodGraceSeconds=5),
                 jobs=[job])
    trace_bytes = json.dumps(trace).encode()
    trace_hash = hashlib.sha256(trace_bytes).hexdigest()
    term_hash = digest(dict(trace['termination'], mode='immediate', actualGraceSeconds=0))
    origin = '2026-01-01T00:00:00Z'
    active = '2026-01-01T00:00:01Z'
    stopped = '2026-01-01T00:00:02Z'
    wall = 1_767_225_600_000_000_000
    images = {name: 'sha256:' + char * 64 for name, char in zip(('controller', 'pytorch', 'lora'), 'abc')}

    def attest(role, uid, component):
        image = images[component]
        return dict(role=role, pod_uid=uid, node='kind-worker', image_id=image,
                    config_id=image, expected_config_id=image)

    controller = dict(attest('controller', 'controller', 'controller'), container_id='containerd://controller')
    env = dict(source_provenance(tmp_path), seeds=[11, 19], policies=list(policies), mode='immediate',
               trace_sha256=trace_hash, termination_sha256=term_hash, images=images, controller_image=controller,
               nodes=[dict(name='kind-worker', info=dict(architecture='amd64', containerRuntimeVersion='containerd://2'))],
               loaded_images={'kind-worker': dict(images)},
               host_image_descriptors={name: dict(platform='linux/amd64', target_digest=img,
                                                   platform_manifest_digest=None, config_id=img)
                                       for name, img in images.items()},
               arrival_jitter_bound_ns=1_000_000_000)
    runs = {}
    for seed in (11, 19):
        for policy in policies:
            suffix = f'{policy}-{seed}'
            job_uid, pod_uid, native_uid, queue_uid = (f'{kind}-{suffix}' for kind in ('job', 'pod', 'native', 'queue'))
            plan = manifest(job, seed, trace)
            run = runs[policy, seed] = Run(policy, seed, trace_hash, 'immediate',
                                          digest({'seed': seed, 'arrivals': [(0, plan)]}), term_hash)
            queue = dict(backfill=False, policy=policy, budget=pool, graceSeconds=0, graceExpiry='UseLastCommitted')
            final = dict(uid=job_uid, name='urgent', createdAt=origin, phase='Succeeded',
                         attempt=dict(number=1, drainedAt=stopped, outcomeReason='Completed'))
            pod = dict(uid=pod_uid, jobUid=job_uid, ownerUid=native_uid, attempt=1, node='kind-worker',
                       nativeGraceSeconds=5, startedAt=active, finishedAt=stopped, exitCode=0, containerRestarts=0,
                       imageID=images['pytorch'], gateImageID=images['controller'], gateStartedAt=active)
            hold = dict(key=dict(jobUID=job_uid, number=1), jobName='urgent', queue=dict(name='bench', uid=queue_uid),
                        resources=pool, reservedAt=active, permittedAt=active, retiredAt=stopped,
                        pod=dict(uid=pod_uid), nativeJob=dict(uid=native_uid), stop=dict(at=stopped),
                        direct=dict(policy=policy, reason='Fits'))
            events = [dict(event=event, step=int(event != 'start'), durationNs=1_000, bundle=[1, 1, 'digest'],
                           attempt=1, podUid=pod_uid, monoNs=index)
                      for index, event in enumerate(('start', 'begin', 'step', 'checkpoint', 'end'))]
            raw = run.observations
            raw.update(queueSpec=queue, appliedQueueSpec=dict(queue), queueUid=queue_uid, manifests=[plan],
                       startWallNs=wall, arrivalJitterBoundNs=1_000_000_000,
                       submissions={'urgent': dict(uid=job_uid, plannedOffsetS=0, sendOffsetNs=0, jitterNs=0,
                                                   wallNs=wall, ackOffsetNs=1, createdAt=origin)},
                       finalJobs={'urgent': final}, jobs=[dict(data=final)], pods=[dict(type='DELETED', data=pod)],
                       ledger=[dict(data=dict(holds=[hold]))], trainer={'urgent': events},
                       controllerImage=dict(controller), finalControllerImage=dict(controller),
                       runtimeImages=[attest('gate', pod_uid, 'controller'), attest('worker', pod_uid, 'pytorch')])
            derive(run, trace, raw)

    def publish():
        traces = tmp_path / 'bench' / 'traces'
        traces.mkdir(parents=True)
        (traces / 'tiny.json').write_bytes(trace_bytes)
        results = tmp_path / gate.BASE
        folder = results / 'immediate'
        folder.mkdir(parents=True)
        (folder / 'trace.json').write_bytes(trace_bytes)
        (folder / 'environment.json').write_text(json.dumps(env))
        for run in runs.values():
            with gzip.open(folder / f'raw-{run.policy}-{run.seed}.json.gz', 'wt') as raw:
                json.dump(vars(run), raw)
        write_summary(folder, list(runs.values()))
        for path in gate.ACCEPTANCE:
            output = results / path
            output.parent.mkdir(exist_ok=True)
            output.write_text(json.dumps({
                'decisions': [{'metric': {'policy': 'CheckpointAware', 'reason': 'PreemptionRequired'}, 'value': [1, '1']}],
                'recoveries': [{'metric': {'__name__': 'kubeml_recovery_duration_seconds_count'}, 'value': [1, '1']}],
            }) if path.endswith('.json') else 'acceptance artifact')
        (results / 'SHA256SUMS').write_text(''.join(
            f'{gate.sha256(tmp_path / path)}  {path}\n' for path in sorted(gate.expected_paths())))

    return env, runs, publish


@pytest.mark.parametrize(('change', 'error'), [
    ('policy', 'queue settings'),
    ('applied-policy', 'queue settings'),
    ('ledger-policy', 'ledger policy'),
    ('seed', 'manifests'),
    ('submission', 'submission identity'),
    ('jitter', 'arrival jitter'),
    ('clock-forward', 'wall clock diverged'),
    ('clock-backward', 'wall clock diverged'),
    ('controller', 'controller'),
    ('changed-controller', 'controller'),
    ('runtime', 'runtime'),
    ('gate', 'runtime'),
    ('worker', 'runtime'),
    ('empty-images', 'image set'),
    ('node-images', 'loaded images'),
    ('reused', 'reused'),
])
def test_checksum_valid_relabeling_and_missing_identity_cannot_promote(campaign, tmp_path, change, error):
    env, runs, publish = campaign
    run = runs['CheckpointAware', 11]
    other_policy = runs['PriorityOnly', 11]
    other_seed = runs['CheckpointAware', 19]
    raw = run.observations
    match change:
        case 'policy':
            run.observations = deepcopy(other_policy.observations)
        case 'applied-policy':
            raw['appliedQueueSpec']['policy'] = 'FIFO'
        case 'ledger-policy':
            raw['ledger'][0]['data']['holds'][0]['direct']['policy'] = 'FIFO'
        case 'seed':
            run.observations = deepcopy(other_seed.observations)
        case 'submission':
            raw['submissions']['urgent']['uid'] = 'different-job'
        case 'jitter':
            raw['submissions']['urgent'].update(sendOffsetNs=1_000_000_001, jitterNs=1_000_000_001,
                                                ackOffsetNs=1_000_000_002)
        case 'clock-forward':
            raw['submissions']['urgent']['wallNs'] += 1_000_000_001
        case 'clock-backward':
            raw['submissions']['urgent']['wallNs'] -= 1_000_000_001
        case 'controller':
            del raw['controllerImage']
        case 'changed-controller':
            raw['finalControllerImage']['container_id'] = 'containerd://restarted'
        case 'runtime':
            del raw['runtimeImages']
        case 'gate':
            del raw['runtimeImages'][0]
        case 'worker':
            raw['runtimeImages'][1]['config_id'] = env['images']['controller']
        case 'empty-images':
            env['images'] = {}
        case 'node-images':
            env['loaded_images']['kind-worker']['pytorch'] = env['images']['controller']
        case 'reused':
            copied = run.observations = deepcopy(other_policy.observations)
            copied['queueSpec']['policy'] = copied['appliedQueueSpec']['policy'] = run.policy
            copied['ledger'][0]['data']['holds'][0]['direct']['policy'] = run.policy
    publish()

    with pytest.raises(ValueError, match=error):
        verify_results(tmp_path)


def test_complete_corroborated_trial_records_can_promote(campaign, tmp_path):
    _, _, publish = campaign
    publish()
    verify_results(tmp_path)
