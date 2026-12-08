"""Reject incomplete, stale, or corrupted evidence before staging a public release."""

import gzip
import hashlib
import json
from math import isclose
from pathlib import Path
import re

from bench.cluster import IMAGE_DIGEST, IMAGE_TAGS
from bench.metrics import REGISTERED_POLICIES, REGISTERED_SEEDS, Run, summarize
from bench.observe import derive
from bench.run import ARRIVAL_JITTER_BOUND_NS, digest, manifest as job_manifest, source_provenance

CAMPAIGNS = {
    'immediate': ('contention', 'immediate', REGISTERED_POLICIES['immediate']),
    'cooperative': ('contention', 'cooperative', REGISTERED_POLICIES['cooperative']),
    'uncontended': ('uncontended', 'immediate', REGISTERED_POLICIES['immediate']),
}
ACCEPTANCE = ('acceptance/cpu-demo.md', 'acceptance/grafana-live-cpu.webp', 'acceptance/live-metrics.json')
REPORTS = ('trace.json', 'environment.json', 'summary.json', 'summary.csv', 'report.md')
BASE = Path('bench/results')
MAX_WALL_DRIFT_NS = 1_000_000_000


def raw_names(policies: tuple[str, ...]) -> list[str]:
    return [f'raw-{policy}-{seed}.json.gz' for seed in REGISTERED_SEEDS for policy in policies]


def sha256(path: Path) -> str:
    with path.open('rb') as file:
        return hashlib.file_digest(file, 'sha256').hexdigest()


def expected_paths() -> set[Path]:
    return {BASE / name for name in ACCEPTANCE} | {
        BASE / label / name
        for label, (_, _, policies) in CAMPAIGNS.items()
        for name in (*REPORTS, *raw_names(policies))
    }

def verify_acceptance(sample: dict) -> None:
    if not (any(row['metric'].get('policy') == 'CheckpointAware'
                and row['metric'].get('reason') == 'PreemptionRequired'
                and float(row['value'][1]) > 0 for row in sample['decisions'])
            and any(row['metric'].get('__name__') == 'kubeml_recovery_duration_seconds_count'
                    and float(row['value'][1]) > 0 for row in sample['recoveries'])):
        raise ValueError('acceptance sample must show live preemption and recovery')


def check_image(record: dict, role: str, component: str, loaded: dict) -> None:
    reported = record['image_id']
    configs = loaded.get(record['node'], {})
    config = configs.get(component)
    if (record['role'] != role or not record['pod_uid'] or record.get('error') or not config
            or not isinstance(reported, str) or not IMAGE_DIGEST.fullmatch(reported.split('://', 1)[-1].rsplit('@', 1)[-1])
            or record['config_id'] != config or record['expected_config_id'] != config):
        raise ValueError(f'{role} runtime image attestation does not match the loaded image')
    if role == 'controller' and not record['container_id']:
        raise ValueError('controller container identity is missing')


def verify_environment_images(env: dict) -> dict:
    images = env['images']
    if images.keys() != IMAGE_TAGS.keys() or any(not IMAGE_DIGEST.fullmatch(config) for config in images.values()):
        raise ValueError('environment image set is missing immutable config IDs')
    nodes = {node['name']: node['info'] for node in env['nodes']}
    loaded = env['loaded_images']
    if (not nodes or len(nodes) != len(env['nodes']) or nodes.keys() != loaded.keys()
            or any(configs != images for configs in loaded.values())):
        raise ValueError('loaded images do not match the environment image set on every node')
    architectures = {info['architecture'] for info in nodes.values()}
    if len(architectures) != 1 or any(not info['containerRuntimeVersion'].startswith('containerd://')
                                      for info in nodes.values()):
        raise ValueError('environment nodes do not match the registered container runtime platform')
    platform = 'linux/' + next(iter(architectures))
    descriptors = env['host_image_descriptors']
    if descriptors.keys() != images.keys():
        raise ValueError('host descriptors do not match the environment image set')
    for component, descriptor in descriptors.items():
        target, manifest = descriptor['target_digest'], descriptor['platform_manifest_digest']
        if (descriptor['platform'] != platform or descriptor['config_id'] != images[component]
                or not IMAGE_DIGEST.fullmatch(target)
                or (target != images[component] if manifest is None else not IMAGE_DIGEST.fullmatch(manifest))):
            raise ValueError(f'{component} host descriptor does not match the environment image set')
    check_image(env['controller_image'], 'controller', 'controller', loaded)
    return loaded


def verify_runtime_images(raw: dict, job_uids: dict[str, str], loaded: dict) -> set[str]:
    controller = raw['controllerImage']
    check_image(controller, 'controller', 'controller', loaded)
    if raw['finalControllerImage'] != controller:
        raise ValueError('controller Pod or container changed during the trial')

    # Match the same immutable references and started roles the live replay checks.
    roles = {'gate': 'controller', 'worker': 'pytorch'}
    expected, needed, pod_uids = {}, set(), set()
    for event in raw['pods']:
        pod = event['data']
        uid = pod['uid']
        if not uid or pod['jobUid'] not in job_uids:
            raise ValueError('runtime Pod does not belong to a submitted job')
        pod_uids.add(uid)
        for role, image, started in (
            ('gate', pod['gateImageID'], pod['gateStartedAt'] or pod.get('gateContainerID')),
            ('worker', pod['imageID'], pod['startedAt'] or pod.get('containerID')),
        ):
            if started:
                needed.add((uid, role))
                if role == 'worker':
                    needed.add((uid, 'gate'))
            if image:
                expected.setdefault((uid, role, image), pod['node'])
    observed = set()
    for record in raw['runtimeImages']:
        uid, role, image = record['pod_uid'], record['role'], record['image_id']
        key = (uid, role, image)
        if key not in expected or record['node'] != expected[key] or key in observed:
            raise ValueError('runtime image record does not match a unique Pod observation')
        check_image(record, role, roles[role], loaded)
        observed.add(key)
    if observed != expected.keys() or not needed <= {(uid, role) for uid, role, _ in observed}:
        raise ValueError('missing gate or worker runtime image attestation')
    return pod_uids


def verify_trial_observations(run: Run, trace: dict, plans: list[dict], loaded: dict, seen_uids: set[str]) -> None:
    metrics, waits = run.metrics, run.urgent_wait_s
    try:
        raw = run.observations
        submissions = raw['submissions']
        final_jobs = raw['finalJobs']
        if submissions.keys() != {row['name'] for row in trace['jobs']} or submissions.keys() != final_jobs.keys():
            raise ValueError('submission observations do not match the trace')
        if raw['manifests'] != plans:
            raise ValueError('submitted manifests do not match the registered trace and seed')
        term = trace['termination']
        queue = {**trace['queue'], 'policy': run.policy, 'budget': trace['pool'],
                 'graceSeconds': term[run.mode + 'GraceSeconds'], 'graceExpiry': term['graceExpiry']}
        if raw['queueSpec'] != queue or any(raw['appliedQueueSpec'].get(key) != value for key, value in queue.items()):
            raise ValueError('recorded and applied queue settings do not match the registered trial')
        queue_uid = raw['queueUid']
        if not queue_uid:
            raise ValueError('applied queue UID is missing')
        queue_identity = {'name': 'bench', 'uid': queue_uid}
        if raw['arrivalJitterBoundNs'] != ARRIVAL_JITTER_BOUND_NS:
            raise ValueError('recorded arrival jitter bound does not match the registered bound')
        job_uids = {}
        for row in trace['jobs']:
            name = row['name']
            entry = submissions[name]
            late = entry['sendOffsetNs'] - int(row['at'] * 1e9)
            if (not 0 <= late <= ARRIVAL_JITTER_BOUND_NS or entry['jitterNs'] != late
                    or entry['plannedOffsetS'] != row['at'] or entry['ackOffsetNs'] < entry['sendOffsetNs']):
                raise ValueError(f'{name} does not match the registered arrival jitter bound or planned arrival')
            wall_elapsed = entry['wallNs'] - raw['startWallNs']
            if abs(wall_elapsed - entry['sendOffsetNs']) > MAX_WALL_DRIFT_NS:
                raise ValueError(f'{name} wall clock diverged from the monotonic replay clock')
            uid = entry['uid']
            final = final_jobs[name]
            if (entry.get('error') or not uid or uid in job_uids or not entry['createdAt']
                    or (name, uid, entry['createdAt']) != (final['name'], final['uid'], final['createdAt'])):
                raise ValueError(f'{name} submission identity does not match the observed job')
            job_uids[uid] = name
        for event in raw['jobs']:
            obj = event['data']
            entry = submissions.get(obj['name'])
            if not entry or (obj['uid'], obj['createdAt']) != (entry['uid'], entry['createdAt']):
                raise ValueError('submission identity does not match the job watch')
        policies = set()
        for event in raw['ledger']:
            ledger = event['data']
            for hold in ledger.get('holds') or ():
                if hold['queue'] != queue_identity or job_uids.get(hold['key']['jobUID']) != hold['jobName']:
                    raise ValueError('ledger hold does not match the applied queue and submitted job')
                if direct := hold.get('direct'):
                    policies.add(direct['policy'])
            if decision := ledger.get('decision'):
                if decision['queue'] != queue_identity:
                    raise ValueError('ledger decision does not match the applied queue')
                policies.add(decision['policy'])
        if policies != {run.policy}:
            raise ValueError('ledger policy does not match the registered trial')
        pod_uids = verify_runtime_images(raw, job_uids, loaded)
        owned_uids = set(job_uids) | pod_uids | {queue_uid}
        if len(owned_uids) != len(job_uids) + len(pod_uids) + 1 or owned_uids & seen_uids:
            raise ValueError('reused queue, submitted job, or worker Pod UID')
        derive(run, trace, raw)
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f'incomplete trial observations: {run.policy} seed {run.seed}: {error}') from error

    for recorded, observed in ((metrics, run.metrics), (waits, run.urgent_wait_s)):
        if recorded.keys() != observed.keys() or any(
            not isclose(recorded[key], value, rel_tol=1e-12, abs_tol=1e-12)
            if isinstance(value, float) and type(recorded[key]) in (int, float)
            else type(recorded[key]) is not type(value) or recorded[key] != value
            for key, value in observed.items()
        ):
            raise ValueError(f'trial metrics differ from observations: {run.policy} seed {run.seed}')
    run.metrics, run.urgent_wait_s = metrics, waits
    seen_uids.update(owned_uids)


def verify_results(root: Path) -> None:
    manifest = BASE / 'SHA256SUMS'
    checksums = {}
    for line in (root / manifest).read_text().splitlines():
        checksum, _, name = line.partition('  ')
        path = Path(name)
        if not re.fullmatch(r'[0-9a-f]{64}', checksum) or path.as_posix() != name or path in checksums:
            raise ValueError(f'invalid evidence checksum entry: {line}')
        checksums[path] = checksum
    expected = expected_paths()
    if missing := expected - checksums.keys():
        raise ValueError(f'missing registered evidence: {", ".join(sorted(map(str, missing)))}')
    actual = {path.relative_to(root) for path in (root / BASE).rglob('*') if not path.is_dir()}
    if checksums.keys() != expected or actual != expected | {manifest}:
        raise ValueError('unexpected content in the release evidence directory or manifest')
    for path, checksum in checksums.items():
        file = root / path
        if not file.is_file() or file.resolve() != root.resolve() / path or sha256(file) != checksum:
            raise ValueError(f'evidence checksum mismatch: {path}')

    verify_acceptance(json.loads((root / BASE / 'acceptance/live-metrics.json').read_bytes()))
    provenance = source_provenance(root)
    images = None
    seen_uids = set()
    for label, (trace_name, mode, policies) in CAMPAIGNS.items():
        folder = root / BASE / label
        trace_path = root / 'bench' / 'traces' / f'{trace_name}.json'
        fingerprint = sha256(trace_path)
        if sha256(folder / 'trace.json') != fingerprint:
            raise ValueError(f'{label} trace does not match the frozen input')
        trace = json.loads(trace_path.read_bytes())
        urgent_jobs = {job['name'] for job in trace['jobs'] if job['priority'] == 100}
        term = trace['termination']
        termination = digest({**term, 'mode': mode, 'actualGraceSeconds': term[mode + 'GraceSeconds']})
        env = json.loads((folder / 'environment.json').read_bytes())
        if (env['seeds'] != list(REGISTERED_SEEDS) or env['policies'] != list(policies) or env['mode'] != mode
                or env['trace_sha256'] != fingerprint or env['termination_sha256'] != termination
                or env['arrival_jitter_bound_ns'] != ARRIVAL_JITTER_BOUND_NS or env.get('error')
                or any(env.get(key) != value for key, value in provenance.items())):
            raise ValueError(f'{label} environment does not match the registered campaign or release source')
        try:
            loaded = verify_environment_images(env)
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError(f'{label} environment image evidence: {error}') from error
        if images is None:
            images = env['images']
        if env['images'] != images:
            raise ValueError(f'{label} used a different image set')
        runs = []
        for seed in REGISTERED_SEEDS:
            plans = [job_manifest(row, seed, trace) for row in trace['jobs']]
            arrivals = digest({'seed': seed, 'arrivals': [
                (row['at'], plan) for row, plan in zip(trace['jobs'], plans, strict=True)
            ]})
            for policy in policies:
                with gzip.open(folder / f'raw-{policy}-{seed}.json.gz', 'rt') as raw:
                    run = Run(**json.load(raw))
                if (run.seed != seed or run.policy != policy or run.mode != mode or run.trace_hash != fingerprint
                        or run.termination_hash != termination or run.arrivals_hash != arrivals or run.gpu_evidence
                        or run.urgent_wait_s.keys() != urgent_jobs or run.metrics.get('waste_cpu_core_s') is None
                        or run.error is not None or run.metrics.get('successful_jobs') != len(trace['jobs'])
                        or run.metrics.get('duplicate_admissions') != 0 or run.metrics.get('budget_violation_transitions') != 0):
                    raise ValueError(f'{label} invalid trial: {policy} seed {seed}')
                verify_trial_observations(run, trace, plans, loaded, seen_uids)
                runs.append(run)
        summary = summarize(runs)
        recomputed = {'gpu': summary.gpu, 'policies': summary.policies, 'comparisons': summary.comparisons}
        if json.loads((folder / 'summary.json').read_bytes()) != recomputed:
            raise ValueError(f'{label} summary does not match the full raw cohort')


if __name__ == '__main__':
    try:
        verify_results(Path(__file__).resolve().parents[1])
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise SystemExit(f'release evidence: {error}') from None
    print('Verified all registered CPU trials and live acceptance evidence.')
